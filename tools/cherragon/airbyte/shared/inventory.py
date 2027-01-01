"""Print only deployment identity, resource fields and container status from YAML."""
import json
import sys

import yaml


def inventory(objects):
    for obj in objects:
        if not obj:
            continue
        kind = obj["kind"]
        if kind in {"List", "PodList", "DeploymentList"}:
            yield from inventory(obj["items"])
            continue
        if kind not in {"Pod", "Deployment", "StatefulSet", "Job"}:
            continue
        metadata = obj["metadata"]
        spec = obj["spec"] if kind == "Pod" else obj["spec"]["template"]["spec"]
        status = obj.get("status", {})
        running = {
            container["name"]: container
            for group in ("containerStatuses", "initContainerStatuses")
            for container in status.get(group, [])
        }
        for group in ("initContainers", "containers"):
            for container in spec.get(group, []):
                actual = running.get(container["name"], {})
                yield {
                    "kind": kind,
                    "namespace": metadata.get("namespace"),
                    "object": metadata["name"],
                    "hook": metadata.get("annotations", {}).get("helm.sh/hook"),
                    "replicas": obj["spec"].get("replicas"),
                    "pod_uid": metadata.get("uid") if kind == "Pod" else None,
                    "phase": status.get("phase"),
                    "node": spec.get("nodeName"),
                    "service_account": spec.get("serviceAccountName"),
                    "container": container["name"],
                    "container_group": group,
                    "image": container["image"],
                    "image_id": actual.get("imageID"),
                    "ready": actual.get("ready"),
                    "restarts": actual.get("restartCount"),
                    "state": next(iter(actual.get("state", {})), None),
                    "resources": container.get("resources", {}),
                    "overhead": spec.get("overhead", {}),
                }


if __name__ == "__main__":
    for container in inventory(yaml.safe_load_all(sys.stdin)):
        print(json.dumps(container))
