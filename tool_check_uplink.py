# -*- coding: utf-8 -*-
"""
网关上行链路排查工具。

在网关上运行，依次检查到 MinIO 的网络质量：
  1. 网卡 MTU
  2. ICMP ping 丢包率与时延
  3. 路径 MTU（不分片大包探测，判断是否存在"小包通、大包不通"的黑洞）
  4. TCP 建连耗时与失败率
  5. 真实上传/下载测试，并对比测试前后的 TCP 重传计数
  6. 上传过程中最长"卡顿"时间（超过发送超时就会报 Connection aborted / timed out）

用法：
  python3 tool_check_uplink.py                      # 从 config/config.json 读取 MinIO 配置
  python3 tool_check_uplink.py --host 10.0.5.10 --port 9000 --count 100
  python3 tool_check_uplink.py --no-upload          # 只做 ping / MTU / TCP 检查
  python3 tool_check_uplink.py --size-mb 16 --config /path/to/config.json

只依赖标准库；上传测试需要已安装 minio 包（未安装时自动跳过）。
"""
import argparse
import io
import json
import os
import platform
import re
import socket
import subprocess
import sys
import time

CONFIG_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'config', 'config.json')
MTU_PROBE_PAYLOAD = 1472  # 1500 MTU 对应的最大 ICMP 载荷（1500 - 20 IP - 8 ICMP）
MTU_PROBE_FLOOR = 1200
UPLOAD_STALL_WARN = 2.0  # 上传过程中相邻两次进度回调的最大间隔告警阈值（秒）
PING_LOSS_WARN = 1.0  # ping 丢包率告警阈值（%）
TCP_RETRANS_WARN = 1.0  # TCP 重传率告警阈值（%）

warnings = []


def warn(msg):
    warnings.append(msg)
    print(f"  [异常] {msg}")
    return msg


def ok(msg):
    print(f"  [正常] {msg}")


def section(title):
    print(f"\n===== {title} =====")


def run(cmd, timeout):
    """执行命令，返回 (returncode, stdout+stderr)。"""
    try:
        proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                              timeout=timeout, universal_newlines=True)
        return proc.returncode, proc.stdout
    except FileNotFoundError:
        return None, f"命令不存在: {cmd[0]}"
    except subprocess.TimeoutExpired:
        return None, "命令执行超时"


def load_target(args):
    """确定目标 host / port，并返回 MinIO 配置（用于上传测试）。"""
    minio_cfg = None
    host, port = args.host, args.port
    if args.config and os.path.exists(args.config):
        try:
            with open(args.config, 'r', encoding='utf-8') as f:
                minio_cfg = json.load(f).get('minio')
        except (ValueError, OSError) as exc:
            print(f"读取配置文件失败，忽略: {exc}")
    if not host and minio_cfg:
        endpoint = minio_cfg.get('endpoint', '')
        if ':' in endpoint:
            host, port_str = endpoint.rsplit(':', 1)
            port = int(port_str) if port_str.isdigit() else port
        else:
            host = endpoint
    if not host:
        print("无法确定目标地址，请用 --host 指定或提供配置文件。")
        sys.exit(2)
    try:
        ip = socket.gethostbyname(host)
    except socket.gaierror:
        print(f"无法解析主机名: {host}")
        sys.exit(2)
    if ip != host:
        print(f"目标: {host} -> {ip}:{port}")
    else:
        print(f"目标: {host}:{port}")
    print(f"系统: {platform.platform()}  Python {platform.python_version()}")
    return host, ip, port, minio_cfg


# ---------------------------------------------------------------- 1. 网卡 MTU
def check_interface_mtu(ip):
    section("1. 网卡 MTU")
    default_ifaces = set()
    try:
        with open('/proc/net/route') as f:
            for line in f.readlines()[1:]:
                fields = line.split()
                if fields[1] == '00000000':
                    default_ifaces.add(fields[0])
    except OSError:
        pass

    mtus = {}
    try:
        for name in os.listdir('/sys/class/net'):
            path = os.path.join('/sys/class/net', name, 'mtu')
            try:
                with open(path) as f:
                    mtus[name] = int(f.read().strip())
            except (OSError, ValueError):
                continue
    except OSError:
        pass

    if not mtus:
        print("  无法读取网卡 MTU（/sys/class/net 不可用）")
        return None

    for name, mtu in sorted(mtus.items()):
        tag = "  <- 默认路由网卡" if name in default_ifaces else ""
        print(f"  {name:<16} MTU {mtu}{tag}")

    if default_ifaces:
        default_mtu = min(mtus[i] for i in default_ifaces if i in mtus)
        if default_mtu < 1500:
            warn(f"默认路由网卡 MTU 为 {default_mtu}（小于 1500），若对端路径 MTU 更小需确认是否匹配")
        else:
            ok(f"默认路由网卡 MTU = {default_mtu}")
        return default_mtu
    print("  未找到默认路由，无法判断哪块网卡是上行口")
    return None


# ---------------------------------------------------------------- 2. ICMP ping
def check_ping(ip, count):
    section(f"2. ICMP ping（{count} 个包）")
    interval = 0.2
    rc, out = run(['ping', '-n', '-q', '-i', str(interval), '-c', str(count), '-W', '2', ip],
                  timeout=count * max(interval, 1) + count + 10)
    if rc is None:
        print(f"  ping 执行失败: {out}")
        return None

    m_loss = re.search(r'(\d+(?:\.\d+)?)% packet loss', out)
    m_rtt = re.search(r'(?:round-trip|rtt)[^\n=]*=\s*([\d.]+)/([\d.]+)/([\d.]+)', out)
    m_count = re.search(r'(\d+) (?:packets )?transmitted, (\d+|no) (?:packets )?received', out)

    if m_count:
        print(f"  发送 {m_count.group(1)}，接收 {m_count.group(2)}")
    if 'unreachable' in out.lower():
        print("  ping 输出中出现 Unreachable，可能是路由/ARP 问题")

    if m_loss:
        loss = float(m_loss.group(1))
        if m_rtt:
            rtt_min, rtt_avg, rtt_max = (float(x) for x in m_rtt.groups())
            print(f"  丢包率 {loss}%  RTT 最小/平均/最大 = {rtt_min:.1f}/{rtt_avg:.1f}/{rtt_max:.1f} ms")
            if rtt_max > rtt_avg * 5 and rtt_max > 200:
                warn(f"时延抖动大：平均 {rtt_avg:.1f} ms，最大 {rtt_max:.1f} ms")
            else:
                ok(f"时延稳定，平均 {rtt_avg:.1f} ms")
        else:
            print(f"  丢包率 {loss}%（无 RTT 数据）")
        if loss >= 100:
            warn("ping 全部丢包：ICMP 可能被中间设备过滤，不代表业务不通，请看第 3、4 项")
        elif loss > PING_LOSS_WARN:
            warn(f"ICMP 丢包率 {loss}%，高于 {PING_LOSS_WARN}%")
        else:
            ok(f"ICMP 丢包率 {loss}%")
        return loss

    print(f"  无法解析 ping 输出:\n{out.strip()}")
    return None


# ---------------------------------------------------------------- 3. 路径 MTU
def ping_df(ip, size):
    """发送不分片的大包，返回 True/False，None 表示系统 ping 不支持该选项。"""
    rc, out = run(['ping', '-n', '-q', '-M', 'do', '-s', str(size), '-c', '2', '-W', '1', ip],
                  timeout=10)
    if rc is None and 'not found' in out:
        return None
    if rc == 0:
        return True
    if rc == 2 or 'invalid option' in out or 'unrecognized option' in out or 'bad option' in out:
        return None
    return False


def check_path_mtu(ip):
    section("3. 路径 MTU（不分片大包探测）")
    top = ping_df(ip, MTU_PROBE_PAYLOAD)
    if top is None:
        print("  当前系统的 ping 不支持 -M do（如 busybox），跳过该项")
        return None
    if top:
        ok(f"{MTU_PROBE_PAYLOAD} 字节载荷（IP 包 1500 字节）可不分片直达")
        return MTU_PROBE_PAYLOAD + 28

    size = MTU_PROBE_PAYLOAD
    while size > MTU_PROBE_FLOOR:
        size -= 72
        if ping_df(ip, size):
            break
    if size <= MTU_PROBE_FLOOR:
        warn(f"大包全部不通（载荷 {MTU_PROBE_FLOOR}~{MTU_PROBE_PAYLOAD} 字节），"
             f"存在 MTU 黑洞或链路严重丢包")
        return None
    warn(f"路径 MTU 黑洞：最大可通过载荷 {size} 字节，对应路径 MTU ≈ {size + 28}（标准为 1500）。"
         f"小包（心跳、建连）正常、大文件上传会卡死，与视频上传失败现象吻合。"
         f"可在网关执行 `sysctl -w net.ipv4.tcp_mtu_probing=1` 临时缓解，"
         f"并把默认路由网卡 MTU 调整为不超过 {size + 28}")
    return size + 28


# ---------------------------------------------------------------- 4. TCP 建连
def check_tcp_connect(ip, port, count):
    section(f"4. TCP 建连 {ip}:{port}（{count} 次）")
    times, failures = [], 0
    for _ in range(count):
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(5)
        start = time.perf_counter()
        try:
            s.connect((ip, port))
            times.append((time.perf_counter() - start) * 1000)
        except OSError as exc:
            failures += 1
            print(f"  建连失败: {exc}")
        finally:
            s.close()
        time.sleep(0.1)
    if times:
        print(f"  成功 {len(times)} 次，失败 {failures} 次，"
              f"耗时 最小/平均/最大 = {min(times):.0f}/{sum(times) / len(times):.0f}/{max(times):.0f} ms")
        if failures == 0:
            ok("TCP 端口可达")
    if failures:
        warn(f"TCP 建连失败 {failures}/{count} 次")
    return failures == 0


# ---------------------------------------------------------------- 5. TCP 重传统计
def read_tcp_stats():
    """读取 /proc/net/snmp 与 /proc/net/netstat 中的 TCP 计数器。"""
    stats = {}
    for path in ('/proc/net/snmp', '/proc/net/netstat'):
        try:
            with open(path) as f:
                lines = f.read().splitlines()
        except OSError:
            continue
        for i in range(0, len(lines) - 1, 2):
            names, values = lines[i].split(), lines[i + 1].split()
            if not names or not names[0].lower().startswith('tcp'):
                continue
            for name, value in zip(names[1:], values[1:]):
                try:
                    stats[name] = stats.get(name, 0) + int(value)
                except ValueError:
                    continue
    return stats


def report_tcp_retrans(before, after, label):
    sent = after.get('OutSegs', 0) - before.get('OutSegs', 0)
    retrans = after.get('RetransSegs', 0) - before.get('RetransSegs', 0)
    timeouts = after.get('TCPTimeouts', 0) - before.get('TCPTimeouts', 0)
    if sent <= 0:
        print(f"  {label}: 期间无 TCP 报文发送计数")
        return
    rate = retrans * 100.0 / sent
    print(f"  {label}: 发送 {sent} 段，重传 {retrans} 段（{rate:.2f}%），"
          f"重传超时事件 {timeouts} 次")
    if rate > TCP_RETRANS_WARN:
        warn(f"{label} TCP 重传率 {rate:.2f}%，高于 {TCP_RETRANS_WARN}%，上行链路存在丢包")
    else:
        ok(f"{label} TCP 重传率 {rate:.2f}%")


# ---------------------------------------------------------------- 6. 上传测试
class ProgressRecorder:
    def __init__(self):
        self.last = None
        self.max_gap = 0.0
        self.gaps = []

    def set_meta(self, object_name, total_length):
        self.total = total_length
        self.last = time.perf_counter()

    def update(self, length):
        now = time.perf_counter()
        if self.last is not None:
            self.gaps.append((now - self.last, length))
        self.last = now


def describe_gaps(recorder):
    if not recorder.gaps:
        return
    gaps = sorted(recorder.gaps, reverse=True)
    recorder.max_gap = gaps[0][0]
    total_bytes = sum(n for _, n in gaps)
    top = ', '.join(f"{n // 1024}KB 用时 {t:.1f}s" for t, n in gaps[:3])
    slow_share = sum(n for t, n in gaps if t > UPLOAD_STALL_WARN) * 100.0 / max(total_bytes, 1)
    print(f"  共 {len(gaps)} 次进度回调，相邻两次最长间隔 {recorder.max_gap:.1f}s；"
          f"最慢的几次: {top}")
    print(f"  耗时超过 {UPLOAD_STALL_WARN:.0f}s 的区间承载了 {slow_share:.1f}% 的数据")


def check_upload(minio_cfg, args, ip, port):
    section("6. 真实上传 / 下载测试")
    try:
        import urllib3
        from minio import Minio
    except ImportError:
        print("  未安装 minio 包，跳过上传测试（只依赖标准库的部分已完成）")
        return None

    access_key = args.access_key or (minio_cfg or {}).get('access_key')
    secret_key = args.secret_key or (minio_cfg or {}).get('secret_key')
    bucket = args.bucket or (minio_cfg or {}).get('bucket_name')
    secure = (minio_cfg or {}).get('secure', False)
    if not (access_key and secret_key and bucket):
        print("  缺少 access_key / secret_key / bucket_name，跳过上传测试")
        return None

    endpoint = f"{ip}:{port}"
    part_size = 5 * 1024 * 1024
    size = args.size_mb * 1024 * 1024
    data = os.urandom(1 << 20) * (size >> 20)
    object_name = "_uplink_probe/probe_%d.bin" % int(time.time())

    client = Minio(
        endpoint, access_key=access_key, secret_key=secret_key, secure=secure,
        http_client=urllib3.PoolManager(
            timeout=urllib3.Timeout(connect=60, read=300), maxsize=10,
        ),
    )

    before = read_tcp_stats()
    recorder = ProgressRecorder()
    start = time.perf_counter()
    try:
        client.put_object(bucket, object_name, io.BytesIO(data), len(data),
                           part_size=part_size, num_parallel_uploads=1, progress=recorder)
    except Exception as exc:
        elapsed = time.perf_counter() - start
        print(f"  上传失败（{elapsed:.1f}s 后）: {type(exc).__name__}: {str(exc)[:300]}")
        warn(f"上传 {args.size_mb}MB 失败，与业务程序现象一致")
        describe_gaps(recorder)
        report_tcp_retrans(before, read_tcp_stats(), "上传阶段")
        return False

    elapsed = time.perf_counter() - start
    print(f"  上传 {args.size_mb}MB 成功，耗时 {elapsed:.1f}s，平均速度 "
          f"{args.size_mb / elapsed:.2f} MB/s（{args.size_mb / elapsed * 8:.1f} Mbps）")
    describe_gaps(recorder)
    report_tcp_retrans(before, read_tcp_stats(), "上传阶段")
    if recorder.max_gap > UPLOAD_STALL_WARN:
        warn(f"上传过程中出现 {recorder.max_gap:.1f}s 的卡顿，"
             f"发送超时必须大于该值，否则会报 Connection aborted / timed out")
    else:
        ok(f"上传过程中无超过 {UPLOAD_STALL_WARN:.0f}s 的卡顿")

    # 下载对比，用于判断上下行是否对称
    before = read_tcp_stats()
    start = time.perf_counter()
    received = 0
    try:
        response = client.get_object(bucket, object_name)
        for chunk in response.stream(256 * 1024):
            received += len(chunk)
        response.close()
        response.release_conn()
        elapsed = time.perf_counter() - start
        print(f"  下载 {received >> 20}MB 耗时 {elapsed:.1f}s，平均速度 "
              f"{received / 1048576 / elapsed:.2f} MB/s")
        report_tcp_retrans(before, read_tcp_stats(), "下载阶段")
    except Exception as exc:
        print(f"  下载测试失败: {type(exc).__name__}: {str(exc)[:300]}")
    finally:
        try:
            client.remove_object(bucket, object_name)
        except Exception as exc:
            print(f"  清理测试对象失败（请手动删除 {object_name}）: {exc}")
    return True


def main():
    parser = argparse.ArgumentParser(description="网关上行链路排查工具")
    parser.add_argument('--config', default=CONFIG_PATH, help='配置文件路径（读取 minio 节）')
    parser.add_argument('--host', help='目标 IP 或主机名，默认取配置中的 MinIO 地址')
    parser.add_argument('--port', type=int, default=9000, help='目标端口，默认 9000')
    parser.add_argument('--count', type=int, default=50, help='ping 次数，默认 50')
    parser.add_argument('--tcp-count', type=int, default=10, help='TCP 建连测试次数，默认 10')
    parser.add_argument('--size-mb', type=int, default=8, help='上传测试文件大小（MB），默认 8')
    parser.add_argument('--no-upload', action='store_true', help='跳过上传/下载测试')
    parser.add_argument('--access-key', help='覆盖配置中的 access_key')
    parser.add_argument('--secret-key', help='覆盖配置中的 secret_key')
    parser.add_argument('--bucket', help='覆盖配置中的 bucket_name')
    args = parser.parse_args()

    host, ip, port, minio_cfg = load_target(args)

    check_interface_mtu(ip)
    check_ping(ip, args.count)
    check_path_mtu(ip)
    check_tcp_connect(ip, port, args.tcp_count)
    if args.no_upload:
        print("\n已跳过上传/下载测试")
    else:
        check_upload(minio_cfg, args, ip, port)

    section("结论")
    if warnings:
        print("发现以下问题：")
        for item in warnings:
            print(f"  - {item}")
    else:
        print("各项检查均正常，未发现明显丢包、MTU 或卡顿问题")
    return 1 if warnings else 0


if __name__ == '__main__':
    sys.exit(main())
