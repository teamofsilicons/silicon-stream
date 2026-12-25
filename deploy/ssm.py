#!/usr/bin/env python3
"""Run a secret-free shell script on the Stream host through SSM and wait for it (bounded).

Never put secrets in the script: SSM keeps command text. The host fetches its own secret.
"""
import argparse
import json
import pathlib
import subprocess
import time

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("instance")
parser.add_argument("script", type=pathlib.Path)
parser.add_argument("--timeout", type=int, default=900)
parser.add_argument("--region", default="us-west-2")
parser.add_argument("--comment", default="Silicon Stream deployment")
args = parser.parse_args()


def aws(*argv):
    result = subprocess.run(["aws", "--profile", "silicon-deployment", "--region", args.region, "--no-cli-pager", *argv],
                            capture_output=True, text=True, check=True)
    return json.loads(result.stdout)


response = aws("ssm", "send-command", "--document-name", "AWS-RunShellScript", "--instance-ids", args.instance,
               "--parameters", json.dumps({"commands": [args.script.read_text()], "executionTimeout": [str(args.timeout)]}),
               "--comment", args.comment)
command = response["Command"]["CommandId"]
print(json.dumps({"command_id": command, "instance_id": args.instance}), flush=True)
deadline = time.monotonic() + args.timeout + 60
while time.monotonic() < deadline:
    time.sleep(4)
    try:
        result = aws("ssm", "get-command-invocation", "--command-id", command, "--instance-id", args.instance)
    except subprocess.CalledProcessError as error:
        if "InvocationDoesNotExist" in error.stderr:
            continue
        raise
    if result["Status"] in ("Pending", "InProgress", "Delayed"):
        continue
    print(json.dumps({key: result.get(key) for key in ["Status", "ResponseCode", "StandardOutputContent", "StandardErrorContent"]}, indent=2))
    raise SystemExit(0 if result["Status"] == "Success" else 1)
raise SystemExit("The SSM command did not finish in time")
