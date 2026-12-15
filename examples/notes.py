"""A small FastAPI client of ReplicaStore. Run on loopback for local study."""

from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Annotated

from fastapi import FastAPI, HTTPException, Path as URLPath
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from replicastore.client import Client
from replicastore.common import OBJECT, Problem

app = FastAPI(title="Notes on ReplicaStore", version="1.0")


class Note(BaseModel):
    text: str = Field(min_length=1, max_length=8192)


@app.exception_handler(Problem)
async def storage_error(_, exc: Problem):
    status = 404 if exc.status == 404 else 503
    return JSONResponse({"detail": "Note missing" if status == 404 else "Storage unavailable"},
                        status_code=status)


@app.post("/notes", status_code=201)
def create_note(note: Note):
    """The gateway takes care of chunking rules and replica placement."""
    client = Client.configured()
    with TemporaryDirectory() as work:
        source = Path(work) / "note.txt"
        source.write_text(note.text, encoding="utf-8")
        oid = client.upload(source, quiet=True)
    return {"id": oid}


@app.get("/notes/{oid}", response_model=Note)
def read_note(oid: Annotated[str, URLPath(pattern=f"^{OBJECT}$")]):
    client = Client.configured()
    info = client.api("GET", f"/v1/objects/{oid}/manifest")
    if info["name"] != "note.txt" or info["size"] > 32768:
        raise HTTPException(404, "Note missing")
    with TemporaryDirectory() as work:
        destination = Path(work) / "note.txt"
        client.download(oid, destination)
        try:
            return Note(text=destination.read_bytes().decode("utf-8"))
        except ValueError as exc:
            raise HTTPException(422, "Invalid note") from exc
