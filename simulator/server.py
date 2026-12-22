"""HTTP API and static page. Run: python -m simulator.server"""
import json
import logging
import os
from pathlib import Path
from typing import Optional

import uvicorn
from fastapi import FastAPI
from fastapi.responses import FileResponse, StreamingResponse
from pydantic import BaseModel, Field

from . import brain
from .graph import simulate
from .models import Spec, SpecError

app = FastAPI(title="AI Distributed Systems Simulator")
STATIC = Path(__file__).parent / "static"
log = logging.getLogger("simulator")


class SimulateRequest(BaseModel):
    description: str = Field("", max_length=4000)
    spec: Optional[Spec] = None  # set when re-running an edited system
    use_claude: bool = True


@app.get("/")
def page():
    return FileResponse(STATIC / "index.html", headers={"Cache-Control": "no-cache"})


@app.get("/api/status")
def status():
    return dict(claude=brain.available(), model=brain.MODEL)


@app.post("/api/simulate")
def run(req: SimulateRequest):
    def stream():
        try:
            mind = brain.Brain() if req.use_claude and brain.available() else None
            for event in simulate(req.description, req.spec, mind):
                yield f"data: {json.dumps(event)}\n\n"
        except SpecError as e:
            yield f"data: {json.dumps(dict(type='error', text=str(e)))}\n\n"
        except Exception:
            log.exception("simulation failed")
            yield f"data: {json.dumps(dict(type='error', text='The simulation stopped unexpectedly. See the server log.'))}\n\n"
    return StreamingResponse(stream(), media_type="text/event-stream", headers={"Cache-Control": "no-cache"})


if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=int(os.environ.get("PORT", "8000")))
