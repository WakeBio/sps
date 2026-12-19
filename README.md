# sps
A simple publish/subscribe (sps), pure Python, library with equality-based content filtering at the source.
Publish objects and subscribe to classes with an optional dictionary of fields and values to filter on. Nodes
can be connected in any acyclic graph.

```python
from sps import Node
import time

class TemperatureMsg:
  def __init__(self, location, temp_c):
    self.location = location
    self.temp_c = temp_c

def temp_callback(msg):
  print(f"{msg.location}: {msg.temp_c}")

node = Node()
node.subscribe(TemperatureMsg, temp_callback, {"location" : "outside"})

time.sleep(1)

node.publish(TemperatureMsg("inside", 21))
node.publish(TemperatureMsg("outside", 5))

time.sleep(1)

node.stop()
node.join()
```


