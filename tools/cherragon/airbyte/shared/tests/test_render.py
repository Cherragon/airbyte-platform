"""Offline chart regressions. Requires Helm 3 and PyYAML with no cluster access."""
import os
from pathlib import Path
import subprocess
import unittest

import yaml


SHARED = Path(__file__).resolve().parents[1]
AIRBYTE = SHARED.parent
CHART = Path(os.environ.get("AIRBYTE_TEST_CHART", AIRBYTE.parents[2] / "charts/v2/airbyte"))
ROLES = {
    "cron", "manifest-server", "server", "temporal", "worker",
    "workload-api-server", "workload-launcher",
}


def chart_flags(profile):
    flags = [
        "-n", "airbyte", "-f", str(SHARED / "values.yaml"),
        "-f", str(SHARED / f"{profile}.yaml"),
        "-f", str(SHARED / "tests/render-site.yaml"),
        "-f", str(AIRBYTE / "account-values.yaml"),
    ]
    if profile == "aws":
        flags += ["-f", str(SHARED / "tests/render-aws.yaml")]
    return flags


def render(profile, *overrides):
    return subprocess.run(
        ["helm", "template", "airbyte", str(CHART), *chart_flags(profile), *overrides],
        check=False, capture_output=True, text=True,
    )


def resources(manifest):
    return {
        (doc["kind"], doc["metadata"]["name"]): doc
        for doc in yaml.safe_load_all(manifest) if doc
    }


def pod_env(container):
    return {entry["name"]: entry for entry in container.get("env", [])}


class SharedChart(unittest.TestCase):
    def test_default_install_still_renders(self):
        result = subprocess.run(
            ["helm", "template", "airbyte", str(CHART), "-n", "airbyte"],
            check=True, capture_output=True, text=True,
        )
        self.assertIn(("StatefulSet", "airbyte-db"), resources(result.stdout))
        self.assertIn(("StatefulSet", "airbyte-minio"), resources(result.stdout))

    def test_shared_profiles(self):
        for profile in ("local", "aws"):
            with self.subTest(profile=profile):
                subprocess.run(
                    ["helm", "lint", str(CHART), "--strict", *chart_flags(profile)],
                    check=True, capture_output=True, text=True,
                )
                result = render(profile)
                self.assertEqual(0, result.returncode, result.stderr)
                docs = resources(result.stdout)
                deployments = {
                    name.removeprefix("airbyte-"): doc
                    for (kind, name), doc in docs.items() if kind == "Deployment"
                }
                self.assertEqual(ROLES, set(deployments))
                for kind, name in docs:
                    self.assertNotIn(kind, {"StatefulSet", "PersistentVolumeClaim", "Role", "RoleBinding"})
                    self.assertNotIn("minio", name)
                    self.assertNotEqual("airbyte-db-svc", name)
                    if kind == "Service":
                        self.assertEqual("ClusterIP", docs[kind, name]["spec"].get("type", "ClusterIP"))

                config = docs["ConfigMap", "airbyte-airbyte-env"]["data"]
                self.assertEqual("true", config["API_AUTHORIZATION_ENABLED"])
                self.assertEqual("0.0.0-abr-fixture", config["AIRBYTE_VERSION"])
                self.assertEqual("s3", config["STORAGE_TYPE"])
                self.assertEqual("airbyte-jobs", config["JOB_KUBE_NAMESPACE"])
                self.assertEqual("airbyte-job", config["JOB_KUBE_SERVICEACCOUNT"])
                self.assertEqual("airbyte-job-dataplane", config["DATAPLANE_CLIENT_SECRET_SECRET_NAME"])
                self.assertNotIn("MINIO_ENDPOINT", config)
                chart_secret = docs["Secret", "airbyte-airbyte-secrets"]["stringData"]
                self.assertNotIn("DATABASE_PASSWORD", chart_secret)
                self.assertNotIn("AWS_SECRET_ACCESS_KEY", chart_secret)

                bootloader = docs["Pod", "airbyte-bootloader"]
                annotations = bootloader["metadata"]["annotations"]
                self.assertEqual("pre-install,pre-upgrade", annotations["helm.sh/hook"])
                self.assertEqual("airbyte-bootloader", bootloader["spec"]["serviceAccountName"])
                boot_env = pod_env(bootloader["spec"]["containers"][0])
                self.assertEqual("airbyte-database", boot_env["DATABASE_PASSWORD"]["valueFrom"]["secretKeyRef"]["name"])
                self.assertEqual("airbyte-auth-bootstrap", boot_env["AB_INSTANCE_ADMIN_PASSWORD"]["valueFrom"]["secretKeyRef"]["name"])
                for key in ("airbyte-airbyte-env", "airbyte-airbyte-telemetry-env"):
                    hook = docs["ConfigMap", key]["metadata"]["annotations"]
                    self.assertLess(int(hook["helm.sh/hook-weight"]), int(annotations["helm.sh/hook-weight"]))

                for role, deployment in deployments.items():
                    spec = deployment["spec"]["template"]["spec"]
                    for container in spec.get("initContainers", []) + spec["containers"]:
                        self.assertEqual(len(pod_env(container)), len(container.get("env", [])))
                    if role in {"server", "workload-api-server", "cron"}:
                        env = pod_env(spec["containers"][0])
                        self.assertEqual("true", env["CREDENTIAL_AUTHORITY_ENABLED"]["value"])
                    if role == "workload-launcher":
                        self.assertEqual("airbyte-launcher", spec["serviceAccountName"])
                        env = pod_env(spec["containers"][0])
                        self.assertEqual("airbyte-job-storage", env["AIRBYTE_WORKLOAD_S3_SECRET_NAME"]["value"])

                server_env = pod_env(deployments["server"]["spec"]["template"]["spec"]["containers"][0])
                temporal = deployments["temporal"]["spec"]["template"]["spec"]
                for container in [temporal["initContainers"][0], temporal["containers"][0]]:
                    env = pod_env(container)
                    self.assertEqual("true", env["SKIP_DB_CREATE"]["value"])
                    self.assertEqual("airbyte-temporal-database", env["POSTGRES_PWD"]["valueFrom"]["secretKeyRef"]["name"])
                    self.assertEqual("POSTGRES_SEEDS", env["POSTGRES_SEEDS"]["valueFrom"]["configMapKeyRef"]["key"])
                    self.assertIn("VISIBILITY_DBNAME", env)
                if profile == "local":
                    self.assertEqual("http://floci:4566", config["AIRBYTE_S3_ENDPOINT"])
                    self.assertEqual("true", config["AIRBYTE_S3_PATH_STYLE_ACCESS"])
                    self.assertEqual("false", config["SQL_TLS_ENABLED"])
                    self.assertEqual("airbyte-platform-storage", server_env["AWS_SECRET_ACCESS_KEY"]["valueFrom"]["secretKeyRef"]["name"])
                else:
                    self.assertEqual("instanceProfile", config["AWS_AUTHENTICATION_TYPE"])
                    self.assertNotIn("AWS_ACCESS_KEY_ID", result.stdout)
                    self.assertNotIn("airbyte-platform-storage", result.stdout)
                    accounts = {name: item["spec"]["template"]["spec"]["serviceAccountName"] for name, item in deployments.items()}
                    self.assertEqual({
                        "server": "airbyte-platform", "worker": "airbyte-platform", "workload-api-server": "airbyte-platform",
                        "workload-launcher": "airbyte-launcher", "cron": "airbyte-runtime",
                        "manifest-server": "airbyte-runtime", "temporal": "airbyte-runtime"}, accounts)
                    self.assertIn("sslmode=verify-full", config["DATABASE_URL"])
                    self.assertEqual("temporal-pg.example.internal", config["POSTGRES_SEEDS"])
                    self.assertEqual("true", config["SQL_HOST_VERIFICATION"])
                    self.assertEqual("false", config["POSTGRES_TLS_DISABLE_HOST_VERIFICATION"])
                    self.assertEqual("db-ca", temporal["initContainers"][0]["volumeMounts"][0]["name"])

    def test_only_the_bootloader_uses_the_migration_route(self):
        url = "jdbc:postgresql://pg.example.internal:5432/airbyte_migrations?sslmode=verify-full"
        for flags, key in ([], "DATABASE_URL"), (["--set", f"global.database.migrationUrl={url}"], "DATABASE_MIGRATION_URL"):
            result = render("aws", *flags)
            self.assertEqual(0, result.returncode, result.stderr)
            docs = resources(result.stdout)
            config = docs["ConfigMap", "airbyte-airbyte-env"]["data"]
            self.assertEqual(url if flags else None, config.get("DATABASE_MIGRATION_URL"))
            self.assertIn("/airbyte?", config["DATABASE_URL"])
            boot_env = pod_env(docs["Pod", "airbyte-bootloader"]["spec"]["containers"][0])
            self.assertEqual(key, boot_env["DATABASE_URL"]["valueFrom"]["configMapKeyRef"]["key"])
            for role in ("server", "worker", "workload-api-server", "cron"):
                spec = docs["Deployment", f"airbyte-{role}"]["spec"]["template"]["spec"]
                env = pod_env(spec["containers"][0])
                self.assertEqual("DATABASE_URL", env["DATABASE_URL"]["valueFrom"]["configMapKeyRef"]["key"])

    def test_job_pull_secrets_have_no_blank_or_repeated_name(self):
        for flags in ([], ["--set", "global.jobs.kube.mainContainerImagePullSecret=registry-login"]):
            result = render("local", "--set", "global.imagePullSecrets[0].name=registry-login", *flags)
            self.assertEqual(0, result.returncode, result.stderr)
            config = resources(result.stdout)["ConfigMap", "airbyte-airbyte-env"]["data"]
            self.assertEqual("registry-login", config["JOB_KUBE_MAIN_CONTAINER_IMAGE_PULL_SECRET"])

    def test_native_job_resource_fallback(self):
        result = render(
            "local",
            "--set-string", "global.jobs.resources.requests.cpu=100m",
            "--set-string", "global.jobs.resources.limits.cpu=200m",
            "--set-string", "global.workloads.resources.mainContainer.cpu.request=300m",
            "--set-string", "global.workloads.resources.mainContainer.cpu.limit=",
            "--set-string", "global.workloads.resources.replication.cpu.request=500m",
            "--set-string", "workloadLauncher.env_vars.SPEC_JOB_MAIN_CONTAINER_CPU_REQUEST=50m",
            "--set", "global.workloads.resources.useConnectorResourceDefaults=false",
        )
        self.assertEqual(0, result.returncode, result.stderr)
        docs = resources(result.stdout)
        config = docs["ConfigMap", "airbyte-airbyte-env"]["data"]
        self.assertEqual("300m", config["JOB_MAIN_CONTAINER_CPU_REQUEST"])
        self.assertEqual("200m", config["JOB_MAIN_CONTAINER_CPU_LIMIT"])
        self.assertEqual("500m", config["REPLICATION_ORCHESTRATOR_CPU_REQUEST"])
        self.assertEqual("", config["REPLICATION_ORCHESTRATOR_CPU_LIMIT"])
        self.assertEqual("5G", config["FILE_TRANSFER_EPHEMERAL_STORAGE_REQUEST"])
        self.assertEqual("5G", config["FILE_TRANSFER_EPHEMERAL_STORAGE_LIMIT"])
        self.assertEqual("false", config["CONNECTOR_SPECIFIC_RESOURCE_DEFAULTS_ENABLED"])
        launcher = docs["Deployment", "airbyte-workload-launcher"]["spec"]["template"]["spec"]["containers"][0]
        self.assertEqual("50m", pod_env(launcher)["SPEC_JOB_MAIN_CONTAINER_CPU_REQUEST"]["value"])

        default = render("local")
        self.assertEqual(0, default.returncode, default.stderr)
        defaults = resources(default.stdout)["ConfigMap", "airbyte-airbyte-env"]["data"]
        self.assertEqual("true", defaults["CONNECTOR_SPECIFIC_RESOURCE_DEFAULTS_ENABLED"])

    def test_dedicated_workload_namespace_quota(self):
        result = render("local", "-f", str(SHARED / "tests/render-quota.yaml"))
        self.assertEqual(0, result.returncode, result.stderr)
        quota = resources(result.stdout)["ResourceQuota", "airbyte-workload-budget"]
        self.assertEqual("airbyte-jobs", quota["metadata"]["namespace"])
        self.assertEqual("3", quota["spec"]["hard"]["pods"])
        self.assertEqual("5Gi", quota["spec"]["hard"]["requests.ephemeral-storage"])

        incomplete = render("local", "--set", "global.workloads.namespaceQuota.enabled=true")
        self.assertNotEqual(0, incomplete.returncode)
        self.assertIn("Workload quota requires", incomplete.stderr)

    def test_refuses_unsafe_or_incomplete_overrides(self):
        cases = [
            ("local", "postgresql.enabled=true"),
            ("local", "global.version=dev"),
            ("local", "minio.enabled=true"),
            ("local", "global.auth.enabled=false"),
            ("local", "global.jobs.kube.serviceAccount=airbyte-launcher"),
            ("local", "global.storage.bucket.log=abr-test-state"),
            ("local", "global.storage.s3.pathStyleAccess=false"),
            ("local", "cron.enabled=false"),
            ("local", "server.replicaCount=0"),
            ("local", "global.temporal.cloud.enabled=true"),
            ("local", "global.cloudSqlProxy.enabled=true"),
            ("local", "global.serviceAccountName=airbyte-launcher"),
            ("local", "server.serviceAccountName=airbyte-bootloader"),
            ("local", "global.env_vars.AIRBYTE_S3_ENDPOINT=http://unexpected.invalid"),
            ("local", "server.env_vars.STORAGE_BUCKET_STATE=unrelated-bucket"),
            ("local", "worker.secrets.AWS_ACCESS_KEY_ID=unexpected"),
            ("local", "global.env_vars.AIRBYTE_WORKLOAD_S3_SECRET_NAME=other-secret"),
            ("local", "workloadLauncher.dataPlane.clientIdSecretName=airbyte-runtime-auth"),
            ("local", "workloadLauncher.dataPlane.clientSecret=unexpected"),
            ("local", "global.env_vars.DATAPLANE_CLIENT_SECRET_SECRET_NAME=other-secret"),
            ("local", "workloadLauncher.extraEnv[0].name=AIRBYTE_WORKLOAD_S3_SECRET_NAME"),
            ("local", "temporal.env_vars.DBNAME=unrelated-db"),
            ("local", "global.env_vars.SKIP_DB_CREATE=false"),
            ("aws", "temporal.env_vars.SQL_HOST_NAME=unexpected.invalid"),
            ("aws", "global.database.url=jdbc:postgresql://pg.example/airbyte?sslmode=require"),
            ("local", "server.env_vars.API_AUTHORIZATION_ENABLED=false"),
            ("local", "workloadApiServer.extraEnv[0].name=API_AUTHORIZATION_ENABLED"),
            ("local", "global.local=true"),
            ("aws", "global.database.url=jdbc:postgresql://pg.example.internal:5432/airbyte?sslmode=verify-full&sslmode=require"),
            ("aws", "global.database.replica.url=jdbc:postgresql://pg.example.internal:5432/airbyte?sslmode=require"),
            ("aws", "global.database.migrationUrl=jdbc:postgresql://pg.example.internal:5432/airbyte?sslmode=require"),
            ("aws", "global.database.migrationUrl=jdbc:postgresql://other.example.internal:5432/airbyte?sslmode=verify-full"),
            ("local", "global.database.migrationUrl=jdbc:postgresql://pg/airbyte?password=x"),
            ("aws", "temporal.database.sqlHostVerification=false"),
            ("local", "global.storage.s3.authenticationType=instanceProfile"),
            ("aws", "global.storage.s3.authenticationType=credentials"),
            ("aws", "global.storage.secretName=airbyte-platform-storage"),
            ("aws", "workloadLauncher.env_vars.AIRBYTE_WORKLOAD_S3_SECRET_NAME="),
            ("aws", "cron.serviceAccountName="),
            ("aws", "manifestServer.serviceAccountName=airbyte-platform"),
            ("aws", "temporal.serviceAccountName=airbyte-platform"),
            ("aws", "server.serviceAccountName=airbyte-runtime"),
        ]
        for profile, override in cases:
            with self.subTest(override=override):
                result = render(profile, "--set", override)
                self.assertNotEqual(0, result.returncode)
                self.assertIn("shared-validation.yaml", result.stderr)


if __name__ == "__main__":
    unittest.main()
