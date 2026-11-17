import asyncio
import json
import logging

import aiomqtt

log = logging.getLogger("mqtt-client")


class MqttClient:
    def __init__(self, host, port, username, password, base,
                 on_connect=None, on_message=None, subscriptions=()):
        self.host = host
        self.port = port
        self.username = username
        self.password = password
        self.base = base
        self.on_connect = on_connect
        self.on_message = on_message
        self.subscriptions = list(subscriptions)
        self.queue = asyncio.Queue(maxsize=1000)
        self._pending = None

    def publish(self, topic, payload, qos=1, retain=False):
        item = (f"{self.base}/{topic}", json.dumps(payload), qos, retain)
        if self.queue.full():
            self.queue.get_nowait()     # on jette le plus ancien
        self.queue.put_nowait(item)

    async def _sender(self, client):
        while True:
            if self._pending is None:
                self._pending = await self.queue.get()
            topic, payload, qos, retain = self._pending
            await client.publish(topic, payload, qos=qos, retain=retain)
            self._pending = None

    async def _receiver(self, client):
        async for msg in client.messages:
            if self.on_message:
                self.on_message(str(msg.topic), msg.payload)

    async def run(self):
        will = aiomqtt.Will(f"{self.base}/bridge/state",
                            json.dumps({"state": "offline"}), qos=1, retain=True)
        while True:
            try:
                async with aiomqtt.Client(self.host, self.port,
                                          username=self.username,
                                          password=self.password,
                                          identifier="zigbee-coordinator",
                                          will=will) as client:
                    log.info("connecte a %s:%s", self.host, self.port)
                    for sub in self.subscriptions:
                        await client.subscribe(f"{self.base}/{sub}", qos=1)
                    if self.on_connect:
                        await self.on_connect(client)
                    async with asyncio.TaskGroup() as tg:
                        tg.create_task(self._sender(client))
                        tg.create_task(self._receiver(client))
            except* aiomqtt.MqttError as eg:
                log.warning("connexion MQTT perdue (%s), nouvel essai dans 3 s",
                            eg.exceptions[0])
            await asyncio.sleep(3)