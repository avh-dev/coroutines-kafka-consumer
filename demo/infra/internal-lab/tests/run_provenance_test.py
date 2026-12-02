import importlib.util
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

from run_provenance import record_run_provenance


HELPERS = Path(__file__).resolve().parents[1] / "assets/helpers"
SPEC = importlib.util.spec_from_file_location("observe_images_for_test", HELPERS / "observe-workload-images.py")
assert SPEC is not None and SPEC.loader is not None
OBSERVER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(OBSERVER)


class RunProvenanceTest(unittest.TestCase):
    def test_pod_runtime_image_is_recorded_separately_from_its_build(self) -> None:
        digest = "sha256:" + "d" * 64
        image_id = "sha256:" + "e" * 64
        address = "192.0.2.10:5000"
        image = f"{address}/ckc-perf/demo@{digest}"
        pod = {
            "metadata": {"name": "demo-1", "uid": "pod-uid", "labels": {"ckc.dev/test-run-id": "run-a"}},
            "spec": {
                "nodeName": "controller",
                "containers": [{"name": "app", "image": image}],
            },
            "status": {"containerStatuses": [{"name": "app", "image": image, "imageID": image_id}]},
        }
        stubs_digest = "sha256:" + "f" * 64
        stubs_reference = f"{address}/ckc-perf/demo-stubs@{stubs_digest}"
        stubs_pod = {
            "metadata": {
                "name": "stubs-existing", "uid": "stubs-uid",
                "labels": {"ckc.dev/test-run-id": "shared", "ckc.dev/component": "stubs"},
            },
            "spec": {"nodeName": "controller", "containers": [{"name": "stubs", "image": stubs_reference}]},
            "status": {"containerStatuses": [{"name": "stubs", "image": stubs_reference, "imageID": stubs_reference}]},
        }
        unrelated = {**stubs_pod, "metadata": {
            "name": "unrelated", "uid": "other-uid",
            "labels": {"ckc.dev/test-run-id": "shared", "ckc.dev/component": "other"},
        }}
        revision = {"sha": "b" * 40, "branch": "checkout"}
        builds = {
            "demo": {"registry": address, "sha": "a" * 40, "tag": "aaaaaaaaaaaa-test", "digest": digest},
            "demo-stubs": {"registry": address, "sha": "c" * 40, "tag": "cccccccccccc-test", "digest": stubs_digest},
        }
        with tempfile.TemporaryDirectory() as directory:
            run = Path(directory)
            metadata = run / "run-metadata.json"
            metadata.write_text('{"run_id":"run-a"}', encoding="utf-8")
            output = run / "image-observations.jsonl"
            # The persistent stubs are already running and emit no target-specific update.
            pods = json.dumps({"items": [pod, pod, stubs_pod, unrelated]}).encode()
            with patch.object(OBSERVER.subprocess, "check_output", return_value=pods) as kubectl:
                OBSERVER.observe("run-a", output)
            query = parse_qs(urlsplit(kubectl.call_args.args[0][-1]).query)
            self.assertEqual(["ckc.dev/test-run-id in (run-a,shared)"], query["labelSelector"])
            provenance = record_run_provenance(run, revision, builds)
            stored = json.loads(metadata.read_text(encoding="utf-8"))
            self.assertEqual("run-a", stored["run_id"])
            self.assertEqual(provenance, stored["provenance"])
            self.assertEqual(revision, stored["provenance"]["revision"])
            recorded, stubs = provenance["images"]
            self.assertEqual(builds["demo"], recorded["build"])
            self.assertEqual(image, recorded["reference"])
            self.assertEqual([{
                "container": "app", "image_id": image_id, "node": "controller", "pod": "demo-1", "pod_uid": "pod-uid",
            }], recorded["containers"])
            self.assertEqual("demo-stubs", stubs["service"])
            self.assertEqual(builds["demo-stubs"], stubs["build"])
            self.assertEqual(stubs_reference, stubs["reference"])
            self.assertEqual([{
                "container": "stubs", "image_id": stubs_reference, "node": "controller",
                "pod": "stubs-existing", "pod_uid": "stubs-uid",
            }], stubs["containers"])
