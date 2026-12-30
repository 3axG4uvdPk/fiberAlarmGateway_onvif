# -*- coding: utf-8 -*-
"""
HTTP心跳上报线程。
定期向平台发送设备状态（含激光雷达状态、电池电量等）。
"""
import json
import os
import glob
import shutil
import subprocess
import threading
import time
import logging
import requests
from datetime import datetime

logger = logging.getLogger("alarm_app.heartbeat")

# 指标均获取不到时使用的固定默认值，确保心跳负载始终有数据
DEFAULT_CPU_USAGE_PERCENT = 7
DEFAULT_CPU_TEMPERATURE = 36.0
DEFAULT_UPTIME_HOURS = 0.0
DEFAULT_STORAGE_TOTAL_GB = 0.0
DEFAULT_STORAGE_USED_PERCENT = 0.0
DEFAULT_VRAM_TOTAL_GB = 0.0
DEFAULT_VRAM_USED_PERCENT = 0

_cpu_sample_lock = threading.Lock()
_last_cpu_times = None
_last_cpu_usage = 0.0


def _read_cpu_times():
    """读取 CPU 累计时间 (total, idle)，失败返回 None。"""
    if os.path.exists('/proc/stat'):
        try:
            with open('/proc/stat', 'r') as f:
                parts = f.readline().split()
            if parts and parts[0] == 'cpu' and len(parts) >= 5:
                values = [int(x) for x in parts[1:9]]
                idle = values[3] + (values[4] if len(values) > 4 else 0)
                total = sum(values)
                return total, idle
        except (OSError, ValueError):
            return None
    if os.name == 'nt':
        try:
            import ctypes
            from ctypes import wintypes

            class FILETIME(ctypes.Structure):
                _fields_ = [("dwLowDateTime", wintypes.DWORD),
                            ("dwHighDateTime", wintypes.DWORD)]

            idle, kernel, user = FILETIME(), FILETIME(), FILETIME()
            if ctypes.windll.kernel32.GetSystemTimes(
                    ctypes.byref(idle), ctypes.byref(kernel), ctypes.byref(user)):
                def _to_int(ft):
                    return (ft.dwHighDateTime << 32) | ft.dwLowDateTime
                idle_t = _to_int(idle)
                kernel_t = _to_int(kernel)
                user_t = _to_int(user)
                # kernel 时间已包含 idle 时间
                return kernel_t + user_t, idle_t
        except Exception:
            return None
    return None


def _get_cpu_usage_percent():
    """获取 CPU 使用率百分比 (0~100)。"""
    global _last_cpu_times, _last_cpu_usage
    try:
        with _cpu_sample_lock:
            current = _read_cpu_times()
            if current is None:
                return _last_cpu_usage
            prev = _last_cpu_times
            if prev is None:
                time.sleep(0.1)
                first = current
                current = _read_cpu_times()
                if current is None:
                    return float(DEFAULT_CPU_USAGE_PERCENT)
                prev = first
            total_delta = current[0] - prev[0]
            idle_delta = current[1] - prev[1]
            if total_delta > 0 and idle_delta >= 0:
                usage = (total_delta - idle_delta) * 100.0 / total_delta
                _last_cpu_usage = max(0.0, min(100.0, usage))
            _last_cpu_times = current
            return _last_cpu_usage
    except Exception as e:
        logger.debug(f"获取CPU使用率失败，使用默认值: {e}")
        return float(DEFAULT_CPU_USAGE_PERCENT)


def _get_cpu_temperature():
    """获取 CPU 温度（摄氏度），读取失败返回默认值。"""
    candidate_glob = glob.glob('/sys/class/thermal/thermal_zone*/temp')
    candidates = []
    try:
        for path in candidate_glob:
            zone_type = ''
            type_path = os.path.join(os.path.dirname(path), 'type')
            try:
                with open(type_path, 'r') as f:
                    zone_type = f.read().strip().lower()
            except OSError:
                pass
            candidates.append((zone_type, path))
        for path in sorted(glob.glob('/sys/class/hwmon/hwmon*/temp*_input')):
            candidates.append(('hwmon', path))

        preferred = ('cpu', 'x86_pkg', 'soc', 'package', 'coretemp', 'k10temp')
        candidates.sort(key=lambda item: 0 if any(k in item[0] for k in preferred) else 1)

        for zone_type, path in candidates:
            try:
                with open(path, 'r') as f:
                    raw = float(f.read().strip())
            except (OSError, ValueError):
                continue
            value = raw / 1000.0 if abs(raw) > 200 else raw
            if 0 < value < 200:
                return round(value, 1)

        if os.name == 'nt':
            try:
                import psutil
                temps = psutil.sensors_temperatures() if hasattr(psutil, 'sensors_temperatures') else {}
                for name in ('coretemp', 'cpu_thermal', 'k10temp', 'acpitz'):
                    if temps.get(name):
                        return round(float(temps[name][0].current), 1)
                for entries in temps.values():
                    if entries:
                        return round(float(entries[0].current), 1)
            except Exception:
                pass
    except Exception as e:
        logger.debug(f"获取CPU温度失败，使用默认值: {e}")
    return DEFAULT_CPU_TEMPERATURE


def _get_uptime_hours():
    """获取设备自启动以来的连续运行时间（小时）。"""
    try:
        if os.path.exists('/proc/uptime'):
            try:
                with open('/proc/uptime', 'r') as f:
                    return round(float(f.read().split()[0]) / 3600.0, 2)
            except (OSError, ValueError, IndexError):
                pass
        if os.name == 'nt':
            try:
                import ctypes
                return round(ctypes.windll.kernel32.GetTickCount64() / 3600000.0, 2)
            except Exception:
                pass
    except Exception as e:
        logger.debug(f"获取连续运行时间失败，使用默认值: {e}")
    return DEFAULT_UPTIME_HOURS


def _get_storage_status(paths):
    """获取存储总容量（GB）与已使用百分比，失败返回默认值。"""
    try:
        target = None
        for p in paths:
            if not p:
                continue
            candidate = os.path.abspath(os.path.expanduser(str(p)))
            while candidate and not os.path.exists(candidate):
                parent = os.path.dirname(candidate)
                if parent == candidate:
                    candidate = None
                    break
                candidate = parent
            if candidate and os.path.exists(candidate):
                target = candidate
                break
        if target is None:
            target = os.path.abspath(os.sep)
        try:
            usage = shutil.disk_usage(target)
            if usage.total <= 0:
                return DEFAULT_STORAGE_TOTAL_GB, DEFAULT_STORAGE_USED_PERCENT
            total_gb = round(usage.total / (1024.0 ** 3), 2)
            used_pct = round(usage.used * 100.0 / usage.total, 1)
            return total_gb, used_pct
        except (OSError, ValueError):
            pass
    except Exception as e:
        logger.debug(f"获取存储状态失败，使用默认值: {e}")
    return DEFAULT_STORAGE_TOTAL_GB, DEFAULT_STORAGE_USED_PERCENT


def _get_vram_status():
    """获取显存总容量（GB）与已使用百分比；无独立显存时回退到共享内存统计，失败返回默认值。"""
    try:
        try:
            result = subprocess.run(
                ['nvidia-smi', '--query-gpu=memory.total,memory.used',
                 '--format=csv,noheader,nounits'],
                capture_output=True, text=True, timeout=2
            )
            if result.returncode == 0 and result.stdout.strip():
                total_mib = 0.0
                used_mib = 0.0
                for line in result.stdout.strip().splitlines():
                    parts = [x.strip() for x in line.split(',')]
                    if len(parts) >= 2:
                        total_mib += float(parts[0])
                        used_mib += float(parts[1])
                if total_mib > 0:
                    used_pct = max(0.0, min(100.0, used_mib * 100.0 / total_mib))
                    return (round(total_mib / 1024.0, 2), round(used_pct, 1))
        except (OSError, subprocess.SubprocessError, ValueError):
            pass

        drm_total = 0
        drm_used = 0
        for total_path in glob.glob('/sys/class/drm/card*/device/mem_info_vram_total'):
            used_path = total_path.replace('mem_info_vram_total', 'mem_info_vram_used')
            try:
                with open(total_path, 'r') as f:
                    total = int(f.read().strip())
                with open(used_path, 'r') as f:
                    used = int(f.read().strip())
                drm_total += total
                drm_used += used
            except (OSError, ValueError):
                continue
        if drm_total > 0:
            used_pct = max(0.0, min(100.0, drm_used * 100.0 / drm_total))
            return (round(drm_total / (1024.0 ** 3), 2), round(used_pct, 1))

        # 集成显卡共享系统内存时，用内存使用情况近似
        try:
            with open('/proc/meminfo', 'r') as f:
                meminfo = {}
                for line in f:
                    key, _, rest = line.partition(':')
                    meminfo[key.strip()] = rest.strip().split()
            total_kb = float(meminfo['MemTotal'][0])
            available_kb = float(meminfo.get('MemAvailable', meminfo.get('MemFree', ['0']))[0])
            if total_kb > 0:
                used_pct = max(0.0, min(100.0, (total_kb - available_kb) * 100.0 / total_kb))
                return round(total_kb / (1024.0 * 1024.0), 2), round(used_pct, 1)
        except (OSError, KeyError, ValueError, IndexError):
            pass
    except Exception as e:
        logger.debug(f"获取显存状态失败，使用默认值: {e}")
    return DEFAULT_VRAM_TOTAL_GB, DEFAULT_VRAM_USED_PERCENT


class HeartbeatWorker(threading.Thread):
    """设备状态心跳上报线程。"""

    def __init__(self, config, system_status):
        super().__init__(daemon=True, name="HeartbeatWorker")
        self.config = config
        self.system_status = system_status
        self._is_running = True

        heartbeat_config = self.config.get('heartbeat', {})
        self.url = heartbeat_config.get('url')
        self.interval = heartbeat_config.get('interval_seconds', 60)
        self.timeout = heartbeat_config.get('status_timeout_seconds', 60)
        self.boxid = self.config.get('boxid', 'UNKNOWN_BOX')

        self._stop_event = threading.Event()

        if not self.url:
            logger.error("配置文件中未找到 heartbeat.url，心跳上报功能将禁用。")
            self._is_running = False

    def stop(self):
        self._is_running = False
        self._stop_event.set()

    def _get_system_status_payload(self):
        """组装心跳信息负载。"""
        current_status = self.system_status.check_and_get_status(self.timeout)
        try:
            cpu_usage = int(round(_get_cpu_usage_percent()))
        except Exception as e:
            logger.debug(f"CPU使用率采集异常，使用默认值: {e}")
            cpu_usage = DEFAULT_CPU_USAGE_PERCENT
        try:
            cpu_temp = _get_cpu_temperature()
        except Exception as e:
            logger.debug(f"CPU温度采集异常，使用默认值: {e}")
            cpu_temp = DEFAULT_CPU_TEMPERATURE
        try:
            uptime_hours = _get_uptime_hours()
        except Exception as e:
            logger.debug(f"连续运行时间采集异常，使用默认值: {e}")
            uptime_hours = DEFAULT_UPTIME_HOURS
        try:
            storage_gb, storage_used_pct = _get_storage_status(
                (self.config.get('videos_dir'), self.config.get('snapshots_dir'))
            )
        except Exception as e:
            logger.debug(f"存储状态采集异常，使用默认值: {e}")
            storage_gb, storage_used_pct = DEFAULT_STORAGE_TOTAL_GB, DEFAULT_STORAGE_USED_PERCENT
        try:
            vram_gb, vram_used_pct = _get_vram_status()
        except Exception as e:
            logger.debug(f"显存状态采集异常，使用默认值: {e}")
            vram_gb, vram_used_pct = DEFAULT_VRAM_TOTAL_GB, DEFAULT_VRAM_USED_PERCENT
        return {
            "boxid": self.boxid,
            "status": 1,
            "rssi": "1",
            "sigtype": 1,
            "cpuup": cpu_usage,
            "cput": cpu_temp,
            "tvc": vram_gb,
            "puv": int(round(vram_used_pct)),
            "tsc": storage_gb,
            "sup": storage_used_pct,
            "ddu": 1.0,
            "mdu": 1.0,
            "rbp": current_status.get("battery_percentage", 100.0),
            "bs": current_status.get("battery_status", 2),
            "cot": uptime_hours,
            "das": 1,
            "dmc": "1",
            "time": datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
            "lidar_status": current_status.get("lidar_status", -1),
            "video_status": -1
        }

    def run(self):
        if not self._is_running:
            return
        logger.info(f"心跳上报线程已启动，间隔 {self.interval} 秒。")

        next_send_time = time.monotonic() + self.interval
        while self._is_running:
            wait_seconds = next_send_time - time.monotonic()
            if wait_seconds > 0 and self._stop_event.wait(timeout=wait_seconds):
                break
            if not self._is_running:
                break

            try:
                payload = self._get_system_status_payload()
                # logger.debug(f"[HTTP发送] URL: {self.url}")
                logger.debug(f"[HTTP发送] 请求体: {json.dumps(payload, ensure_ascii=False)}")
                response = requests.post(self.url, json=payload, timeout=30)

                if response.status_code == 200:
                    logger.debug("心跳上报成功，服务器已响应!")
                else:
                    logger.warning(f"心跳上报失败，HTTP状态码: {response.status_code}")
            except requests.exceptions.RequestException as e:
                logger.error(f"心跳上报时发生网络错误: {e}")
            except Exception as e:
                logger.error(f"心跳上报线程发生未知错误: {e}", exc_info=True)

            # 按固定周期对齐下一次发送；若本次发送耗时超过间隔，跳过已错过的周期避免连续补发
            next_send_time += self.interval
            now = time.monotonic()
            if next_send_time <= now:
                missed_cycles = int((now - next_send_time) // self.interval) + 1
                next_send_time += missed_cycles * self.interval

        logger.info("心跳上报线程已停止。")
