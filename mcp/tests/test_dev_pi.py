"""Private control socket to structured MCP, including rejected and duplicate calls."""

import json
import socket
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import dev_mcp
import dev_t3


def test_pi():
    root = Path.home() / "Projects/_tmp/gem-task-dev"
    root.mkdir(exist_ok=True, parents=True)
    with tempfile.TemporaryDirectory(dir=root) as tmp, ThreadPoolExecutor(1) as pool:
        path = Path(tmp) / "control"
        control = dev_t3.start_control_server(path, peer_allowed=lambda *_: True)
        turn = "ap" + "9" * 30
        schema = dict(
            type="object",
            required=["n"],
            properties={"n": {"type": "integer"}},
            additionalProperties=False,
        )

        def call(name, **args):
            return dev_mcp.call_tool(name, {"turn_id": turn, **args}, cwd=root)

        def ok(result):
            assert not result.get("isError"), result
            return json.loads(result["content"][0]["text"])

        try:
            with socket.socket(socket.AF_UNIX) as sock:
                sock.settimeout(4)
                sock.connect(str(path))
                sock.sendall(
                    (
                        json.dumps(
                            dict(
                                action="pi",
                                turn_id=turn,
                                tools=[dict(name="nonce", parameters=schema)],
                            )
                        )
                        + "\n"
                    ).encode()
                )
                assert json.loads(sock.recv(100))["ok"]
                assert ok(call("pi_tools"))["names"] == ["nonce"]
                assert (
                    ok(
                        dev_mcp.call_tool(
                            "pi_tools", dict(turn_id=turn, name="nonce"), cwd=root
                        )
                    )["parameters"]
                    == schema
                )
                assert call("bash", command="false")["isError"]
                args = dict(
                    turn_id=turn, request_id="one", name="nonce", arguments={"n": 1}
                )

                def invoke(**kwargs):
                    return dev_mcp.call_tool("pi_call", {**args, **kwargs}, cwd=root)

                for change in (
                    dict(turn_id="a" * 32),
                    dict(name="unknown"),
                    dict(arguments={"n": True}),
                    dict(arguments={"n": 1, "extra": 2}),
                ):
                    assert invoke(**change)["isError"]
                future = pool.submit(invoke)
                msg = json.loads(sock.recv(1000))
                assert msg["arguments"] == {"n": 1}
                sock.sendall(
                    (json.dumps(dict(id=msg["id"], content="verified")) + "\n").encode()
                )
                result = ok(future.result(3))
                assert result["content"] == "verified" and ok(invoke()) == result
                assert invoke(arguments={"n": 2})["isError"]
        finally:
            control.close()
        assert call("pi_tools")["isError"]
        assert call("bash", command="false")["content"][0]["text"].startswith(
            "Use pi_tools"
        )


if __name__ == "__main__":
    test_pi()
