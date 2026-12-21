import contextlib
import enum
import logging
import pickle
import queue
import socket
import struct
import threading
import time
import uuid

class Node:

  def __init__(self, parent_ip=None, parent_port=None, server_port=None, parent_reconnect_timeout_s=2):
    self._router_queue = queue.Queue()
    self._callbacks = {}
    self._local_connection = Connection(self._router_queue, self._send_local_callback)
    self._connections = [self._local_connection]
    self._router_thread = threading.Thread(target=self._router_thread_fn, daemon=True)
    self._parent_connection_monitor = ParentConnectionMonitor(parent_ip, parent_port, parent_reconnect_timeout_s, self._new_connection_callback) if parent_ip and parent_port else None
    self._server = Server(server_port, self._new_connection_callback) if server_port else None
    
    self._local_connection.start()
    self._router_thread.start()
    if self._parent_connection_monitor:
      self._parent_connection_monitor.start()
    if self._server:
      self._server.start()
    
  def publish(self, msg):
    fields = msg.sps_encode() if hasattr(msg, "sps_encode") else dict(vars(msg))
    fields.update(msg.sps_class_filter_fields() if hasattr(msg, "sps_class_filter_fields") else {"type_" : type(msg).__name__})
    self.publish_raw(fields)

  def subscribe(self, msg_cls, callback, filter_={}): # callback(msg)
    filter_ = dict(filter_)
    filter_.update(msg_cls.sps_class_filter_fields() if hasattr(msg_cls, "sps_class_filter_fields") else {"type_" : msg_cls.__name__})
    def callback_wrapper(fields, is_loopback):
      if hasattr(msg_cls, "sps_decode"):
        msg = msg_cls.sps_decode(fields)
      else:
        msg = msg_cls.__new__(msg_cls)
        msg.__dict__.update(fields)
        msg.__dict__.pop("type_", None)
      callback(msg)
    return self.subscribe_raw(filter_, callback_wrapper)

  def publish_raw(self, fields):
    self._router_queue.put(MetaMsg(self._local_connection, None, Action.PUBLISH, fields))

  def subscribe_raw(self, filter_, callback): # callback(fields, is_loopback)
    subscription_id = uuid.uuid4().bytes
    self._callbacks[subscription_id] = callback
    self._router_queue.put(MetaMsg(self._local_connection, None, Action.SUBSCRIBE, {"subscription_id":subscription_id, "filter_":filter_}))
    return subscription_id

  def unsubscribe(self, subscription_id):
    self._callbacks.pop(subscription_id, None) # immediately stop receiving messages
    self._router_queue.put(MetaMsg(self._local_connection, None, Action.UNSUBSCRIBE, {"subscription_id":subscription_id}))

  def stop(self):
    self._router_queue.shutdown(immediate=True)

  def join(self):
    self._router_thread.join()
    for connection in self._connections:
      connection.join()
    if self._parent_connection_monitor:
      self._parent_connection_monitor.join()
    if self._server:
      self._server.join()

  # thread functions

  def _router_thread_fn(self):
    try:
      while True:
        mm = self._router_queue.get()
        match mm.action:
          case Action.PUBLISH:
            self._publish_helper(mm)
          case Action.SUBSCRIBE:
            self._subscribe_helper(mm)
          case Action.UNSUBSCRIBE:
            self._unsubscribe_helper(mm)
          case Action.ADD_CONNECTION:
            self._add_connection_helper(mm)
          case Action.REMOVE_CONNECTION:
            self._remove_connection_helper(mm)
          case Action.ROUTE:
            self._route_msg_helper(mm)
    except queue.ShutDown:
      self._shutdown()

  # router helpers

  def _publish_helper(self, mm):
    mm.subscription_ids = set()
    for connection in self._connections:
      mm.subscription_ids |= connection.subscriptions.match(mm.fields)
    mm.action = Action.ROUTE
    self._route_msg_helper(mm)
    
  def _subscribe_helper(self, mm):
    mm.src_connection.subscriptions.add(mm.fields["subscription_id"], mm.fields["filter_"])
    connections = [connection for connection in self._connections if connection not in (mm.src_connection, self._local_connection)]
    for connection in connections:
      connection.send(mm)

  def _unsubscribe_helper(self, mm):
    mm.src_connection.subscriptions.remove(mm.fields["subscription_id"])
    connections = [connection for connection in self._connections if connection not in (mm.src_connection, self._local_connection)]
    for connection in connections:
      connection.send(mm)

  def _add_connection_helper(self, mm):
    new_connection = mm.fields["connection"]
    self._connections.append(new_connection)
    new_connection.start()
    for connection in self._connections: # tell new connection of all subscriptions
      if connection != new_connection:
        for subscription_id, filter_ in connection.subscriptions.snapshot().items():
          new_connection.send(MetaMsg(None, None, Action.SUBSCRIBE, {"subscription_id":subscription_id, "filter_":filter_}))

  def _remove_connection_helper(self, mm):
    old_connection = mm.fields["connection"]
    self._connections.remove(old_connection) # connection is already stopped
    for subscription_id in old_connection.subscriptions.snapshot():
      unsubscribe_mm = MetaMsg(None, None, Action.UNSUBSCRIBE, {"subscription_id":subscription_id})
      for connection in self._connections: # tell connections about unsubscriptions
        if connection != self._local_connection:
          connection.send(unsubscribe_mm)

  def _route_msg_helper(self, mm):
    for connection in self._connections:
      subscription_ids = connection.subscriptions.intersect(mm.subscription_ids)
      if subscription_ids:
        connection.send(MetaMsg(mm.src_connection, subscription_ids, mm.action, mm.fields))
    
  def _shutdown(self):
    for connection in self._connections:
      connection.stop()
    if self._parent_connection_monitor:
      self._parent_connection_monitor.stop()
    if self._server:
      self._server.stop()
    
  # connection helpers
    
  def _new_connection_callback(self, sock):
    connection = Connection(self._router_queue, self._send_remote_callback, self._recv_remote_callback, sock)
    with contextlib.suppress(queue.ShutDown):
      self._router_queue.put(MetaMsg(None, None, Action.ADD_CONNECTION, {"connection" : connection}))
      return connection.stopped

  def _send_local_callback(self, mm, sock):
    is_loopback = mm.src_connection == self._local_connection
    for subscription_id in mm.subscription_ids:
      callback = self._callbacks.get(subscription_id)
      if callback:
        try: 
          callback(mm.fields, is_loopback)
        except Exception:
          logging.exception("SPS callback failed: %r", callback)

  def _send_remote_callback(self, mm, sock):
    subscription_ids, action, fields = mm.subscription_ids, mm.action, mm.fields
    data = pickle.dumps((subscription_ids, action, fields))
    sock.sendall(struct.pack("!I", len(data)))
    sock.sendall(data)

  def _recv_remote_callback(self, mm):
    self._router_queue.put(mm)


class Action(enum.Enum):
  PUBLISH = enum.auto()
  SUBSCRIBE = enum.auto()
  UNSUBSCRIBE = enum.auto()
  ADD_CONNECTION = enum.auto()
  REMOVE_CONNECTION = enum.auto()
  ROUTE = enum.auto()

class MetaMsg:
  def __init__(self, src_connection, subscription_ids, action, fields):
    self.src_connection = src_connection
    self.subscription_ids = subscription_ids
    self.action = action
    self.fields = fields
    
class Connection:
  def __init__(self, router_queue, output_callback, input_callback=None, sock=None):
    self.subscriptions = SubscriptionMap()
    self._stop_once_lock = threading.Lock()
    self._router_queue = router_queue
    self._sock = sock
    self._output_queue = queue.Queue()
    self._output_thread = threading.Thread(target=self._output_fn, args=(output_callback,), daemon=True)
    self._input_thread = threading.Thread(target=self._input_fn, args=(input_callback,), daemon=True) if input_callback else None

  def start(self):
    self._output_thread.start()
    if self._input_thread:
      self._input_thread.start()
      
  def send(self, mm):
    with contextlib.suppress(queue.ShutDown):
      self._output_queue.put(mm)

  def stop(self):
    if self._stop_once_lock.acquire(blocking=False):
      if self._sock:
        with contextlib.suppress(OSError):
          self._sock.shutdown(socket.SHUT_RDWR) # stop
      self._output_queue.shutdown(immediate=True) # raise queue.ShutDown on next put/get 3.13+
      with contextlib.suppress(queue.ShutDown):
        self._router_queue.put(MetaMsg(self, None, Action.REMOVE_CONNECTION, {"connection":self})) # notify router of stopping

  def stopped(self):
    return self._stop_once_lock.locked()

  def join(self):
    self._output_thread.join()
    if self._input_thread:
      self._input_thread.join()

  def _output_fn(self, callback):
    try:
      while True:
        callback(self._output_queue.get(), self._sock)
    except (queue.ShutDown, OSError):
      self.stop()
      
  def _input_fn(self, callback):
    try:
      def recv_all(sock, size):
        data = sock.recv(size, socket.MSG_WAITALL)
        if len(data) != size:
          raise ConnectionError("Socket disconnected")
        return data
      while True:
        size = struct.unpack("!I", recv_all(self._sock, 4))[0]
        (subscription_ids, action, fields) = pickle.loads(recv_all(self._sock, size))
        self._router_queue.put(MetaMsg(self, subscription_ids, action, fields))
    except (queue.ShutDown, OSError):
      self.stop()
  
class SubscriptionMap:
  def __init__(self):
    self._lock = threading.Lock()
    self._by_id = {} # a map of subscription_id -> filter

  def add(self, subscription_id, filter_):
    with self._lock:
      self._by_id[subscription_id] = dict(filter_)

  def remove(self, subscription_id):
    with self._lock:
      self._by_id.pop(subscription_id, None)

  def match(self, fields):
    # NOTE: this can be sped up with _by_ids[_type], or more by adding _by_field_names[_type][(field1,field2,etc)],
    #       and then iterating over all {values:subscription_ids} for matches
    with self._lock:
      start = time.perf_counter()
      items = fields.items()
      subscription_ids = {subscription_id for subscription_id, _filter in self._by_id.items() if _filter.items() <= items}
      elapsed = time.perf_counter() - start
      if elapsed > 0.0001: # 100us
        logging.warning(f"matching {len(self._by_id)} took {elapsed*1000:.2f} ms")
      return subscription_ids

  def intersect(self, subscription_ids):
    with self._lock:
      return self._by_id.keys() & subscription_ids

  def snapshot(self):
    with self._lock:
      return {subscription_id : dict(filter_) for subscription_id, filter_ in self._by_id.items()}


class ParentConnectionMonitor:
  def __init__(self, parent_ip, parent_port, timeout_s, new_connection_callback):
    self._stopping = threading.Event()
    self._thread = threading.Thread(target=self._run, args=(parent_ip, parent_port, timeout_s, new_connection_callback), daemon=True)

  def _run(self, parent_ip, parent_port, timeout_s, new_connection_callback):
    disconnected_fn = None
    while not self._stopping.is_set():
      while not self._stopping.is_set() and disconnected_fn and not disconnected_fn(): # confirm parent is still there every 2 seconds
        self._stopping.wait(1.0)
      while not self._stopping.is_set(): # attempt connection every timeout_s seconds
        try:
          sock = socket.create_connection((parent_ip, parent_port), timeout=0.25)
        except (TimeoutError, ConnectionRefusedError):
          self._stopping.wait(timeout_s)
          continue
        sock.setblocking(True)
        disconnected_fn = new_connection_callback(sock)
        break
    
  def start(self):
    self._thread.start()
    
  def stop(self):
    self._stopping.set()

  def join(self):
    if self._thread.ident: # thread was started
      self._thread.join()


class Server:
  def __init__(self, server_port, new_connection_callback):
    self._stopping = threading.Event()
    self._thread = threading.Thread(target=self._run, args=(server_port, new_connection_callback), daemon=True)

  def _run(self, port, callback):
    server_sock = socket.create_server(("", port))
    server_sock.settimeout(0.2)
    with server_sock:
      while not self._stopping.is_set():
        try:
          sock, addr = server_sock.accept()
        except TimeoutError:
          continue
        sock.setblocking(True)
        callback(sock)
    
  def start(self):
    self._thread.start()
    
  def stop(self):
    self._stopping.set()

  def join(self):
    if self._thread.ident: # thread was started
      self._thread.join()
