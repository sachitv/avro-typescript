"""Records calls between two versions of a protocol with Apache's Avro for Python.

Writes the files in test-data/interop/rpc/python, which the tests of the RPC
transport read. The client has client.avpr and the server has server.avpr.

Run it with `pip install avro==1.12.2 && python scripts/generate_python_rpc_data.py`.
"""

import io
import pathlib

import avro.errors
import avro.ipc
import avro.protocol

DATA = pathlib.Path(__file__).parent.parent / "test-data/interop/rpc/python"
CLIENT = avro.protocol.parse((DATA / "client.avpr").read_text())
SERVER = avro.protocol.parse((DATA / "server.avpr").read_text())


class Responder(avro.ipc.Responder):
    """Returns the item with the requested id."""

    def invoke(self, local_message, request):
        if request["id"] < 0:
            raise avro.errors.AvroRemoteException("negative")
        return {"id": request["id"], "name": "Cup"}


class Recorder:
    """Passes requests to the responder, and writes what both send."""

    remote_name = "recorder"

    def __init__(self):
        self.responder = Responder(SERVER)
        self.count = 0

    def transceive(self, request):
        self.count += 1
        response = self.responder.respond(request)
        for kind, message in ("request", request), ("response", response):
            framed = io.BytesIO()
            avro.ipc.FramedWriter(framed).write_framed_message(message)
            (DATA / f"{self.count}-{kind}.avro").write_bytes(framed.getvalue())
        return response


requestor = avro.ipc.Requestor(CLIENT, Recorder())
# The server does not know the client yet, so this takes two requests.
assert requestor.request("get", {"id": 5}) == {"id": 5}
assert requestor.request("get", {"id": 6}) == {"id": 6}
try:
    requestor.request("get", {"id": -1})
    raise AssertionError("the call did not fail")
except avro.errors.AvroRemoteException as error:
    assert str(error) == "negative"
