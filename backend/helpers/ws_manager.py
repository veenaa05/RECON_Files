import asyncio
from collections import OrderedDict, deque

# Recent messages kept per job so a client that connects after the job started
# (it only learns the run_id from the HTTP response) still receives every event.
_HISTORY_PER_JOB = 200
_HISTORY_MAX_JOBS = 200


class ConnectionManager:
    def __init__(self):
        self.active_connections: dict[str, list] = {}
        self.history: "OrderedDict[str, deque]" = OrderedDict()
        self._lock = asyncio.Lock()

    async def connect(self, websocket, job_id: str):
        await websocket.accept()
        async with self._lock:
            # Replay earlier events, then register — under the lock so nothing is
            # missed or duplicated between the replay and live broadcasts.
            for message in list(self.history.get(job_id, ())):
                try:
                    await websocket.send_json(message)
                except Exception:
                    return
            self.active_connections.setdefault(job_id, []).append(websocket)

    def disconnect(self, websocket, job_id: str):
        if job_id in self.active_connections:
            try:
                self.active_connections[job_id].remove(websocket)
            except ValueError:
                pass
            if not self.active_connections[job_id]:
                del self.active_connections[job_id]

    def _remember(self, job_id: str, message: dict):
        buf = self.history.get(job_id)
        if buf is None:
            buf = self.history[job_id] = deque(maxlen=_HISTORY_PER_JOB)
            while len(self.history) > _HISTORY_MAX_JOBS:
                self.history.popitem(last=False)
        else:
            self.history.move_to_end(job_id)
        buf.append(message)

    async def broadcast(self, job_id: str, message: dict):
        async with self._lock:
            self._remember(job_id, message)
            connections = list(self.active_connections.get(job_id, []))
            dead = []
            for ws in connections:
                try:
                    await ws.send_json(message)
                except Exception:
                    dead.append(ws)
            for ws in dead:
                self.disconnect(ws, job_id)


manager = ConnectionManager()
main_loop = None

# In-memory store for test-reconcile results (keyed by UUID)
_test_reconcile_store = {}


def startup_event():
    global main_loop
    try:
        main_loop = asyncio.get_running_loop()
    except RuntimeError:
        pass


def push_progress(job_id: str, payload: dict):
    if main_loop and main_loop.is_running():
        asyncio.run_coroutine_threadsafe(manager.broadcast(job_id, payload), main_loop)
