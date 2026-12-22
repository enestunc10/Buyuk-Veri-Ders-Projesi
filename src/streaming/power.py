"""Pilde çalışan Windows'ta arka plan süreçleri düşük frekansa alınır (EcoQoS). Ölçümde işlemci 3,3 GHz yerine 1,5 GHz'de kaldı
ve canlı akış geriye düştü. Bir süreç kendisi ve çocukları için bu kısıtlamadan çıkmayı isteyebilir.

Sistem ayarı değişmez, yönetici izni gerekmez, süreç kapanınca etkisi biter.
"""

import ctypes
import platform

import psutil

POWER_THROTTLING = 4                      # PROCESS_INFORMATION_CLASS: ProcessPowerThrottling
EXECUTION_SPEED = 1
SET_INFORMATION, QUERY_LIMITED = 0x0200, 0x1000


class _State(ctypes.Structure):
    _fields_ = [("Version", ctypes.c_ulong), ("ControlMask", ctypes.c_ulong), ("StateMask", ctypes.c_ulong)]


def _call(pid, function, state):
    """Süreç kapanmışsa veya izin yoksa False."""
    kernel = ctypes.WinDLL("kernel32")
    kernel.OpenProcess.restype = ctypes.c_void_p
    handle = kernel.OpenProcess(SET_INFORMATION | QUERY_LIMITED, False, pid)
    if not handle:
        return False
    try:
        size = ctypes.sizeof(state)
        return bool(getattr(kernel, function)(ctypes.c_void_p(handle), POWER_THROTTLING, ctypes.byref(state), size))
    finally:
        kernel.CloseHandle(ctypes.c_void_p(handle))


def full_speed(pids=None):
    """Süreçleri kısıtlamadan çıkar. pids verilmezse bu süreç ve bütün çocukları. Döndürür: başarılı olanlar."""
    if platform.system() != "Windows":
        return []
    if pids is None:
        own = psutil.Process()
        pids = [own.pid, *(child.pid for child in own.children(recursive=True))]
    return [pid for pid in pids if _call(pid, "SetProcessInformation", _State(1, EXECUTION_SPEED, 0))]


def exempt(pid):
    """Süreç kısıtlamadan açıkça çıkarılmış mı?"""
    state = _State(1, 0, 0)
    return _call(pid, "GetProcessInformation", state) and state.ControlMask == EXECUTION_SPEED and state.StateMask == 0
