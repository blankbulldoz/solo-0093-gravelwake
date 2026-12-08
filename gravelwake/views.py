from dataclasses import dataclass
from time import monotonic
from uuid import uuid4

from .errors import RequestError


@dataclass(frozen=True, slots=True)
class Pin:
    token: str
    image: object
    expires: float

    def public(self):
        return {"view": self.token, "sequence": self.image.sequence,
                "generation": self.image.generation, "expires_in": round(max(0, self.expires - monotonic()), 2)}


class Views:
    def __init__(self, capacity=16, lifetime=120):
        self._pins = {}
        self.capacity = capacity
        self.lifetime = lifetime

    def expire(self):
        now = monotonic()
        self._pins = {token: pin for token, pin in self._pins.items() if pin.expires > now}

    def pin(self, image):
        self.expire()
        if len(self._pins) >= self.capacity:
            raise RequestError("固定视图已满，请先释放一个视图", 429)
        pin = Pin(uuid4().hex, image, monotonic() + self.lifetime)
        self._pins[pin.token] = pin
        return pin.public()

    def get(self, token):
        self.expire()
        try:
            return self._pins[token].image
        except KeyError as exc:
            raise RequestError("固定视图已释放、到期或重启失效", 410) from exc

    def release(self, token):
        self.get(token)
        del self._pins[token]

    def list(self):
        self.expire()
        return [pin.public() for pin in self._pins.values()]
