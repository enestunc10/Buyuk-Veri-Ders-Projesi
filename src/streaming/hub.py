"""Sorguların ürettiği son durumu tutar. Pano ve defter Spark'a dokunmadan buradan okur."""

import threading


class Hub:
    def __init__(self):
        self._changed = threading.Condition()
        self._state, self._versions, self.version = {}, {}, 0

    def update(self, **sections):
        with self._changed:
            self.version += 1
            self._state.update(sections)
            self._versions.update(dict.fromkeys(sections, self.version))
            self._changed.notify_all()

    def get(self, name, default=None):
        with self._changed:
            return self._state.get(name, default)

    def since(self, version, timeout=None):
        """Verilen sürümden sonra değişen bölümler. Değişiklik yoksa en çok `timeout` saniye bekler."""
        with self._changed:
            if self.version <= version:
                self._changed.wait(timeout)
            changed = {name: self._state[name] for name, at in self._versions.items() if at > version}
            return changed, self.version
