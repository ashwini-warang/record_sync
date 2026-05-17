class EventProducer:
    def __init__(self, queue):
        self.queue = queue

    def publish(self, event):
        self.queue.append(event)
