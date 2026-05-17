class SyncConsumer:
    def __init__(self, queue, service):
        self.queue = queue
        self.service = service

    def consume_one(self):
        if not self.queue:
            return None

        event = self.queue.pop(0)
        return self.service.process(event)

    def consume_all(self):
        results = []
        while self.queue:
            results.append(self.consume_one())
        return results
