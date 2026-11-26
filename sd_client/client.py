import functools
import json
import logging
import os
import socket
import threading
from collections import namedtuple
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional, Tuple, Union

import jwt
import requests as req

from sd_core.cache import credentials
from sd_core.dirs import get_data_dir
from sd_core.models import Event
from sd_core.server_discovery import get_active_server_url
from sd_transform.heartbeats import heartbeat_merge

from .config import load_config
from .persistqueue import SQLiteQueue
from .persistqueue.exceptions import Empty
from .singleinstance import SingleInstance

logging.getLogger("requests").setLevel(logging.WARNING)
logger = logging.getLogger(__name__)

DEFAULT_REQUEST_TIMEOUT_S = 5.0

QueuedRequest = namedtuple("QueuedRequest", ["endpoint", "data"])
Bucket = namedtuple("Bucket", ["id", "type"])


def _log_request_exception(e: req.RequestException) -> None:
    logger.warning(str(e))
    try:
        d = e.response.json() if e.response is not None else None
        if d is not None:
            logger.warning("Error message received: %s", d)
    except (ValueError, json.JSONDecodeError):
        pass


def _dt_is_tzaware(dt: datetime) -> bool:
    return dt.tzinfo is not None and dt.tzinfo.utcoffset(dt) is not None


def always_raise_for_request_errors(f: Callable[..., req.Response]) -> Callable[..., req.Response]:
    @functools.wraps(f)
    def g(*args, **kwargs) -> req.Response:
        r = f(*args, **kwargs)
        try:
            r.raise_for_status()
        except req.RequestException as e:
            _log_request_exception(e)
            raise
        return r

    return g


def _generate_token() -> Optional[str]:
    """Generate an HS256 JWT from cached user credentials, or None if signed out."""
    cached_credentials = credentials()
    if not cached_credentials:
        return None

    user_key = cached_credentials.get("user_key")
    if not user_key:
        return None

    return jwt.encode(
        {
            "user": "watcher",
            "email": cached_credentials.get("email"),
            "phone": cached_credentials.get("phone"),
        },
        user_key,
        algorithm="HS256",
    )


class ActivityWatchClient:
    def __init__(
        self,
        client_name: str = "unknown",
        testing: bool = False,
        host: Optional[str] = None,
        port: Optional[int] = None,
        protocol: str = "http",
    ) -> None:
        """
        A handy wrapper around the sd-server REST API. The recommended way of interacting with the server.

        Can be used with a `with`-statement as an alternative to manually calling connect and disconnect in a try-finally clause.

        :Example:

        .. literalinclude:: examples/client.py
            :lines: 7-
        """
        self.testing = testing
        self.client_name = client_name
        self.client_hostname = socket.gethostname()

        _config = load_config()
        server_config = _config["server" if not testing else "server-testing"]
        client_config = _config["client" if not testing else "client-testing"]

        self._protocol = protocol
        self._server_host = host or server_config["hostname"]

        configured_port = port if port is not None else server_config.get("port")
        self._fixed_port: Optional[int] = (
            int(configured_port) if configured_port and int(configured_port) != 0 else None
        )

        # Lock per client_name + mode rather than ephemeral port
        mode_tag = "testing" if testing else "prod"
        self.instance = SingleInstance(f"{self.client_name}-{mode_tag}")

        self.commit_interval = client_config["commit_interval"]

        self._session = req.Session()
        self._session.trust_env = False  # Bypass system HTTP_PROXY/HTTPS_PROXY for loopback

        self.request_queue = RequestQueue(self)
        # Dict of each last heartbeat in each bucket
        self.last_heartbeat: Dict[str, Event] = {}

    @property
    def server_address(self) -> str:
        if self._fixed_port is not None:
            return f"{self._protocol}://{self._server_host}:{self._fixed_port}"

        live_url = get_active_server_url(host=self._server_host)
        if not live_url:
            raise req.exceptions.ConnectionError("sd-server is not running or runtime port file is missing")
        return live_url

    # ------------------------------------------------------------------
    # Base HTTP Helpers
    # ------------------------------------------------------------------
    def _url(self, endpoint: str) -> str:
        return f"{self.server_address}/api/0/{endpoint.lstrip('/')}"

    def _get_headers(self) -> Dict[str, str]:
        headers = {
            "Content-Type": "application/json",
            "charset": "utf-8",
        }
        token = _generate_token()
        if token:
            headers["Authorization"] = token
        return headers

    @always_raise_for_request_errors
    def _get(
        self,
        endpoint: str,
        params: Optional[dict] = None,
        timeout: float = DEFAULT_REQUEST_TIMEOUT_S,
    ) -> req.Response:
        return self._session.get(
            self._url(endpoint),
            params=params,
            headers=self._get_headers(),
            timeout=timeout,
        )

    @always_raise_for_request_errors
    def _post(
        self,
        endpoint: str,
        data: Union[List[Any], Dict[str, Any], str],
        params: Optional[dict] = None,
        timeout: float = DEFAULT_REQUEST_TIMEOUT_S,
    ) -> req.Response:
        return self._session.post(
            self._url(endpoint),
            data=json.dumps(data).encode("utf-8"),
            headers=self._get_headers(),
            params=params,
            timeout=timeout,
        )

    @always_raise_for_request_errors
    def _delete(
        self,
        endpoint: str,
        data: Any = None,
        timeout: float = DEFAULT_REQUEST_TIMEOUT_S,
    ) -> req.Response:
        payload = json.dumps(data if data is not None else {}).encode("utf-8")
        return self._session.delete(
            self._url(endpoint),
            data=payload,
            headers=self._get_headers(),
            timeout=timeout,
        )

    def get_info(self) -> dict:
        return self._get("info").json()

    # ------------------------------------------------------------------
    # Event Endpoints
    # ------------------------------------------------------------------
    def get_event(self, bucket_id: str, event_id: int) -> Optional[Event]:
        endpoint = f"buckets/{bucket_id}/events/{event_id}"
        try:
            event = self._get(endpoint).json()
            return Event(**event)
        except req.exceptions.HTTPError as e:
            if e.response is not None and e.response.status_code == 404:
                return None
            raise

    def get_events(
        self,
        bucket_id: str,
        limit: int = -1,
        start: Optional[datetime] = None,
        end: Optional[datetime] = None,
    ) -> List[Event]:
        endpoint = f"buckets/{bucket_id}/events"
        params: Dict[str, str] = {}
        if limit is not None:
            params["limit"] = str(limit)
        if start is not None:
            params["start"] = start.isoformat()
        if end is not None:
            params["end"] = end.isoformat()

        events = self._get(endpoint, params=params).json()
        return [Event(**event) for event in events]

    def insert_event(self, bucket_id: str, event: Event) -> None:
        self._post(f"buckets/{bucket_id}/events", [event.to_json_dict()])

    def insert_events(self, bucket_id: str, events: List[Event]) -> None:
        self._post(f"buckets/{bucket_id}/events", [e.to_json_dict() for e in events])

    def delete_event(self, bucket_id: str, event_id: int) -> None:
        self._delete(f"buckets/{bucket_id}/events/{event_id}")

    def get_eventcount(
        self,
        bucket_id: str,
        limit: int = -1,
        start: Optional[datetime] = None,
        end: Optional[datetime] = None,
    ) -> int:
        endpoint = f"buckets/{bucket_id}/events/count"
        params: Dict[str, str] = {}
        if start is not None:
            params["start"] = start.isoformat()
        if end is not None:
            params["end"] = end.isoformat()

        response = self._get(endpoint, params=params)
        return int(response.text)

    def heartbeat(
        self,
        bucket_id: str,
        event: Event,
        pulsetime: float,
        queued: bool = False,
        commit_interval: Optional[float] = None,
    ) -> None:
        """
        Args:
            bucket_id: The bucket_id of the bucket to send the heartbeat to
            event: The actual heartbeat event
            pulsetime: The maximum amount of time in seconds since the last heartbeat to be merged with the previous heartbeat in sd-server
            queued: Use the sd-client queue feature to queue events if client loses connection with the server
            commit_interval: Override default pre-merge commit interval

        NOTE: This endpoint can use the failed requests retry queue.
              This makes the request itself non-blocking and therefore
              the function will in that case always returns None.
        """

        endpoint = f"buckets/{bucket_id}/heartbeat?pulsetime={pulsetime}"
        _commit_interval = commit_interval or self.commit_interval

        if queued:
            if bucket_id not in self.last_heartbeat:
                self.last_heartbeat[bucket_id] = event
                return

            last_heartbeat = self.last_heartbeat[bucket_id]
            merge = heartbeat_merge(last_heartbeat, event, pulsetime)

            if merge:
                # If last_heartbeat becomes longer than commit_interval
                # then commit, else cache merged.
                diff = last_heartbeat.duration.total_seconds()
                if diff >= _commit_interval:
                    self.request_queue.add_request(endpoint, merge.to_json_dict())
                    self.last_heartbeat[bucket_id] = event
                else:
                    self.last_heartbeat[bucket_id] = merge
            else:
                self.request_queue.add_request(endpoint, last_heartbeat.to_json_dict())
                self.last_heartbeat[bucket_id] = event
        else:
            self._post(endpoint, event.to_json_dict())

    # ------------------------------------------------------------------
    # Bucket Endpoints
    # ------------------------------------------------------------------
    def get_buckets(self) -> dict:
        return self._get("buckets/").json()

    def create_bucket_if_not_exist(self, bucket_id: str, event_type: str) -> None:
        # Note: Does NOT reset self.request_queue so queued offline heartbeats survive restarts
        data = {
            "client": self.client_name,
            "hostname": self.client_hostname,
            "type": event_type,
        }
        self._post(f"buckets/{bucket_id}", data)

    def create_bucket(self, bucket_id: str, event_type: str, queued: bool = False) -> None:
        if queued:
            self.request_queue.register_bucket(bucket_id, event_type)
        else:
            data = {
                "client": self.client_name,
                "hostname": self.client_hostname,
                "type": event_type,
            }
            self._post(f"buckets/{bucket_id}", data)

    def delete_bucket(self, bucket_id: str, force: bool = False) -> None:
        suffix = "?force=1" if force else ""
        self._delete(f"buckets/{bucket_id}{suffix}")

    def setup_bucket(self, bucket_id: str, event_type: str) -> None:
        self.create_bucket(bucket_id, event_type, queued=True)

    # ------------------------------------------------------------------
    # Import & Export
    # ------------------------------------------------------------------
    def export_all(self) -> dict:
        return self._get("export").json()

    def export_bucket(self, bucket_id: str) -> dict:
        return self._get(f"buckets/{bucket_id}/export").json()

    def import_bucket(self, bucket: dict) -> None:
        self._post("import", {"buckets": {bucket["id"]: bucket}})

    # ------------------------------------------------------------------
    # Query & Settings
    # ------------------------------------------------------------------
    def query(
        self,
        query: str,
        timeperiods: List[Tuple[datetime, datetime]],
        name: Optional[str] = None,
        cache: bool = False,
    ) -> List[Any]:
        params: Dict[str, Any] = {}
        if cache:
            if not name:
                raise ValueError("Caching is not allowed without a query name")
            params["name"] = name
            params["cache"] = int(cache)

        # Check that datetimes have timezone information
        # Check if start and stop timeperiods are timezone aware.
        for start, stop in timeperiods:
            if not (_dt_is_tzaware(start) and _dt_is_tzaware(stop)):
                raise ValueError("start/stop needs to have a timezone set")

        data = {
            "timeperiods": [
                f"{start.isoformat()}/{end.isoformat()}" for start, end in timeperiods
            ],
            "query": query.split("\n"),
        }
        return self._post("query/", data, params=params).json()

    def get_setting(self, key: Optional[str] = None) -> Any:
        settings = self._get("settings").json()
        if key:
            return settings.get(key, None)
        return settings

    def set_setting(self, key: str, value: Any) -> None:
        self._post(f"settings/{key}", value)

    # ------------------------------------------------------------------
    # Connect and disconnect
    # ------------------------------------------------------------------
    def __enter__(self) -> "ActivityWatchClient":
        self.connect()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.disconnect()

    def connect(self) -> None:
        if not self.request_queue.is_alive():
            self.request_queue.start()

    def disconnect(self) -> None:
        self.request_queue.stop()
        self.request_queue.join()
        self._session.close()
        # Throw away old thread object, create new one since same thread cannot be started twice
        self.request_queue = RequestQueue(self)


class RequestQueue(threading.Thread):
    """Asynchronously batches and dispatches heartbeats to sd-server.

    Survives:
    - Startup prior to user sign-in (missing credentials)
    - Server crashes and restarts on a new dynamic port
    - User sign-out / account switches
    """

    VERSION = 1
    RECONNECT_INTERVAL_S = 10.0
    EMPTY_POLL_INTERVAL_S = 0.2
    RETRY_BACKOFF_S = 0.5

    def __init__(self, client: ActivityWatchClient) -> None:
        super().__init__(name=f"RequestQueue-{client.client_name}", daemon=True)
        self.client = client
        self.connected = False

        self._stop_event = threading.Event()
        self._queue_lock = threading.Lock()
        self._registered_buckets: List[Bucket] = []

        self._queued_dir = os.path.join(get_data_dir("sd-client"), "queued")
        os.makedirs(self._queued_dir, exist_ok=True)

        self._persistqueue: Optional[SQLiteQueue] = None
        self._active_user_email: Optional[str] = None
        self._current: Optional[QueuedRequest] = None

        self._ensure_persistqueue()

    # ------------------------------------------------------------------
    # Credential & SQLiteQueue Lifecycle
    # ------------------------------------------------------------------
    @staticmethod
    def _valid_credentials() -> Optional[dict]:
        creds = credentials()
        if not creds:
            return None
        if not creds.get("email") or not creds.get("encrypted_db_key") or not creds.get("user_key"):
            return None
        return creds

    def _queue_path_for_user(self, user_email: str) -> str:
        mode_suffix = "-testing" if self.client.testing else ""
        filename = f"{self.client.client_name}{mode_suffix}.{user_email}.v{self.VERSION}.persistqueue"
        return os.path.join(self._queued_dir, filename)

    def _close_persistqueue_unlocked(self) -> None:
        if self._persistqueue is not None:
            try:
                if hasattr(self._persistqueue, "close"):
                    self._persistqueue.close()
            except Exception:
                logger.debug("Ignoring error while closing previous persistqueue", exc_info=True)
            finally:
                self._persistqueue = None
                self._active_user_email = None
                self._current = None

    def _ensure_persistqueue(self) -> bool:
        """
        Ensures `self._persistqueue` is opened for the currently signed-in user.
        Returns False if no valid credentials exist yet.
        """
        creds = self._valid_credentials()
        if creds is None:
            with self._queue_lock:
                self._close_persistqueue_unlocked()
            return False

        user_email = creds["email"]
        with self._queue_lock:
            if self._persistqueue is not None and self._active_user_email == user_email:
                return True

            self._close_persistqueue_unlocked()
            queue_path = self._queue_path_for_user(user_email)
            logger.debug("Opening persistqueue at '%s'", queue_path)

            self._persistqueue = SQLiteQueue(
                queue_path,
                multithreading=True,
                auto_commit=False,
                passwd="test123@",
            )
            self._active_user_email = user_email
            self._current = None
            return True

    # ------------------------------------------------------------------
    # Queue Operations (Thread-Safe)
    # ------------------------------------------------------------------
    def _reset(self) -> None:
        with self._queue_lock:
            if self._persistqueue is not None:
                self._persistqueue.empty()
            self._current = None

    def _get_next(self) -> Optional[QueuedRequest]:
        with self._queue_lock:
            if self._persistqueue is None:
                return None
            if self._current is None:
                try:
                    self._current = self._persistqueue.get(block=False)
                except Empty:
                    return None
            return self._current

    def _task_done(self) -> None:
        with self._queue_lock:
            self._current = None
            if self._persistqueue is not None:
                self._persistqueue.task_done()

    def _qsize(self) -> int:
        with self._queue_lock:
            return self._persistqueue.qsize() if self._persistqueue is not None else 0

    def add_request(self, endpoint: str, data: dict) -> None:
        """Enqueue a heartbeat payload to disk if the user is signed in."""
        assert "/heartbeat" in endpoint
        assert isinstance(data, dict)

        if not self._ensure_persistqueue():
            logger.debug("User not signed in; dropping unauthenticated heartbeat.")
            return

        with self._queue_lock:
            if self._persistqueue is not None:
                self._persistqueue.put(QueuedRequest(endpoint, data))

    def register_bucket(self, bucket_id: str, event_type: str) -> None:
        self._registered_buckets.append(Bucket(bucket_id, event_type))

    # ------------------------------------------------------------------
    # Connection & Dispatch Loop
    # ------------------------------------------------------------------
    def _create_buckets(self) -> None:
        for bucket in self._registered_buckets:
            self.client.create_bucket(bucket.id, bucket.type)

    def _try_connect(self) -> bool:
        if not self._ensure_persistqueue():
            self.connected = False
            return False

        try:
            self._create_buckets()
            self.connected = True
            logger.info("Connection to sd-server established by %s", self.client.client_name)
        except req.RequestException:
            self.connected = False

        return self.connected

    def _dispatch_request(self) -> None:
        if not self._ensure_persistqueue():
            self.connected = False
            return

        request = self._get_next()
        if request is None:
            self.wait(self.EMPTY_POLL_INTERVAL_S)
            return

        try:
            self.client._post(request.endpoint, request.data)
        except (req.exceptions.ConnectionError, req.exceptions.Timeout):
            # Server crashed, hung, or is restarting on a new ephemeral port.
            # Keep `self._current` intact (do NOT call _task_done) so it retries after reconnect.
            self.connected = False
            logger.warning("sd-server unreachable; keeping heartbeat queued until reconnect.")
            self.wait(self.RETRY_BACKOFF_S)
            return
        except req.RequestException as exc:
            status = exc.response.status_code if exc.response is not None else None
            if status is not None and status >= 500:
                logger.error("Server error (%s), retrying heartbeat: %s", status, request.data)
                self.wait(self.RETRY_BACKOFF_S)
                return
            if status == 401:
                self.connected = False
                logger.warning("Unauthorized (401) from sd-server; pausing dispatch until re-auth.")
                self.wait(self.RETRY_BACKOFF_S)
                return
            logger.error("Non-retryable HTTP error (%s), dropping payload: %s", status, request.data)
        except Exception:
            logger.exception("Unexpected error dispatching heartbeat, dropping payload: %s", request.data)

        self._task_done()

    def run(self) -> None:
        self._stop_event.clear()
        while not self.should_stop():
            while not self._try_connect():
                logger.warning(
                    "Not connected to sd-server (or awaiting sign-in), %d requests queued",
                    self._qsize(),
                )
                if self.wait(self.RECONNECT_INTERVAL_S):
                    break

            while self.connected and not self.should_stop():
                self._dispatch_request()

        with self._queue_lock:
            self._close_persistqueue_unlocked()

    def stop(self) -> None:
        self._stop_event.set()

    def wait(self, seconds: float) -> bool:
        return self._stop_event.wait(seconds)

    def should_stop(self) -> bool:
        return self._stop_event.is_set()