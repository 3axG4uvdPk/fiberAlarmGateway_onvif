# -*- coding: utf-8 -*-
"""
MinIO 对象存储管理器。
提供连接管理、自动重连、图片上传和文件上传功能。
重连后自动通知注册的回调函数，用于重试失败的上传任务。
"""
import io
import os
import threading
import time
import logging
import urllib3
from minio import Minio

logger = logging.getLogger("alarm_app.minio")


class MinioManager:
    # socket 超时（秒）。注意 urllib3 在"发送请求体"阶段使用的也是该值
    # （connectionpool.py 在每次请求前把 conn.timeout 设为 connect timeout，
    # 随后 request() 调用 sock.settimeout），read timeout 只作用于发送完成后的等响应阶段。
    # 因此该值过小会导致上传大分片时只要一次写入阻塞超过该时长就抛出
    # ProtocolError('Connection aborted.', TimeoutError('timed out'))。
    # 现场上行链路存在丢包时 TCP 重传退避很容易超过 5 秒，故默认放宽到 60 秒
    # （可由配置项 minio.connect_timeout 覆盖）；
    # 目标主机不可达时单次尝试最多阻塞 60 秒 × 2 次，不会像 SDK 默认 300 秒那样拖死线程。
    DEFAULT_CONNECT_TIMEOUT = 60
    # 发送完请求体后等待响应的超时（秒），由配置项 minio.read_timeout 控制。
    DEFAULT_READ_TIMEOUT = 300
    # 分片大小。S3 规定分片不能小于 5MiB，单个文件不超过 5MiB 时 SDK 自动改为单次
    # 整体 PUT；现场视频一般不超过 30MB，5MiB 分片（最多 6 片）是合适的粒度。
    PART_SIZE = 5 * 1024 * 1024
    # 单次连接尝试的 urllib3 重试次数，失败后由后台重连线程按固定间隔再试
    CONNECT_RETRIES = 1

    def __init__(self, config):
        self.client = None
        self._http_client = None  # 保存 PoolManager 引用，用于连接泄漏防护
        self.bucket_name = ""
        self.base_url = ""
        self.is_available = False
        self.config = config.get('minio')
        self.path_prefix = config.get('minio', {}).get('path_prefix', '').strip('/')
        self.lock = threading.Lock()
        # 连接尝试互斥锁：同一时刻只允许一个线程真正发起网络连接，
        # 其余线程立即返回，避免网络异常时多个线程排队阻塞。
        self._connect_lock = threading.Lock()
        # 上传互斥锁：同一时刻只允许一个上传任务占用带宽（可重入，供内部 try_connect 使用）。
        # 避免多路视频并发上传互相挤占带宽，也避免某个上传失败时清理连接池
        # 把其它线程正在进行的上传连接一并断开。
        self._upload_lock = threading.RLock()

        # 重连回调列表：MinIO 恢复连接后通知所有注册的回调
        self._reconnect_callbacks = []
        self._callbacks_lock = threading.Lock()

        if not self.config:
            logger.error("配置文件中缺少 'minio' 配置节！MinIO功能将禁用。")
            return

        # 注意：此处不再同步调用 try_connect()。首次连接由后台重连线程完成，
        # 确保 MinIO 不可达时不会阻塞程序启动及其它服务的运行。
        self.start_reconnect_thread()

    def build_object_name(self, date_folder, base_filename):
        """根据配置和参数构建完整的 MinIO 对象名。"""
        if self.path_prefix:
            return f"{self.path_prefix}/{date_folder}/{base_filename}"
        else:
            return f"{date_folder}/{base_filename}"

    def register_reconnect_callback(self, callback):
        """注册重连回调函数。回调将在 MinIO 恢复连接时被调用，用于重试失败的上传。"""
        with self._callbacks_lock:
            self._reconnect_callbacks.append(callback)

    def _fire_reconnect_callbacks(self):
        """通知所有注册的回调，MinIO 连接已恢复。"""
        with self._callbacks_lock:
            callbacks = list(self._reconnect_callbacks)
        for cb in callbacks:
            try:
                cb()
            except Exception as exc:
                logger.error(f"执行重连回调时出错: {exc}")

    def _release_http_client(self):
        """关闭并丢弃当前的连接池，防止 socket 泄漏（调用方需持有 self.lock）。"""
        if self._http_client is not None:
            try:
                self._http_client.clear()
            except Exception:
                pass
            self._http_client = None

    def _mark_unavailable(self):
        """将 MinIO 标记为不可用，并立即关闭所有连接以防止 socket 泄漏。

        上传失败时必须调用此方法而非仅设置 is_available = False，
        否则 PoolManager 中的 socket 连接（指向 9000 端口）将不会被关闭，
        导致连接持续泄漏直至耗尽文件描述符。
        """
        with self.lock:
            self.is_available = False
            self.client = None
            self._release_http_client()

    def _create_http_client(self):
        """创建带超时配置的 HTTP 连接池，避免目标主机不可达时长时间阻塞。"""
        connect_timeout = self.config.get(
            'connect_timeout', self.DEFAULT_CONNECT_TIMEOUT
        )
        read_timeout = self.config.get(
            'read_timeout', self.DEFAULT_READ_TIMEOUT
        )
        return urllib3.PoolManager(
            timeout=urllib3.Timeout(connect=connect_timeout, read=read_timeout),
            maxsize=10,
            retries=urllib3.Retry(
                total=self.CONNECT_RETRIES,
                backoff_factor=0.2,
                status_forcelist=[500, 502, 503, 504],
            ),
        )

    def try_connect(self):
        """尝试连接到 MinIO 并验证 bucket。连接成功时触发所有注册的重连回调。

        超时由配置项控制：minio.connect_timeout（默认 60 秒）同时作用于 TCP 连接和
        请求体发送阶段，minio.read_timeout（默认 300 秒）作用于等待响应阶段。

        说明：
            - 仅允许一个上传/连接操作独占，避免在上传进行中清理连接池
              （PoolManager.clear()）把正在传输的连接打断。
            - 上传线程自身持锁重入调用本方法，可正常重连；
              后台重连线程若发现上传正在进行则跳过本轮，由上传线程自行重连。
            - 回调在锁外触发，避免回调内再次调用 try_connect 导致死锁。
        """
        if self.is_available:
            return True

        if not self._upload_lock.acquire(blocking=False):
            logger.debug("有上传任务正在进行，跳过本次连接尝试，避免中断正在进行的上传。")
            return False

        connect_lock_acquired = False
        try:
            if not self._connect_lock.acquire(blocking=False):
                logger.debug("已有线程正在连接 MinIO，跳过本次尝试。")
                return False
            connect_lock_acquired = True

            if self.is_available:
                return True

            with self.lock:
                if self.is_available:
                    return True
                # 关闭旧的连接，防止 socket 连接泄漏
                self.client = None
                self._release_http_client()

            logger.info("正在尝试连接到 MinIO...")
            http_client = None
            try:
                http_client = self._create_http_client()
                client = Minio(
                    endpoint=self.config['endpoint'],
                    access_key=self.config['access_key'],
                    secret_key=self.config['secret_key'],
                    secure=self.config.get('secure', False),
                    http_client=http_client,
                )

                bucket_name = self.config['bucket_name']
                found = client.bucket_exists(bucket_name)
                if not found:
                    raise ValueError(f"MinIO bucket '{bucket_name}' does not exist.")
            except Exception as exc:
                logger.error(f"MinIO 连接尝试失败: {exc}")
                if http_client is not None:
                    try:
                        http_client.clear()
                    except Exception:
                        pass
                with self.lock:
                    self.is_available = False
                    self.client = None
                    self._http_client = None
                return False

            with self.lock:
                self.client = client
                self._http_client = http_client
                self.bucket_name = bucket_name
                self.base_url = f"http://{self.config['endpoint']}/{bucket_name}"
                self.is_available = True
        finally:
            if connect_lock_acquired:
                self._connect_lock.release()
            self._upload_lock.release()

        logger.info(f"成功连接到 MinIO，并确认存储桶 '{bucket_name}' 存在。")
        logger.info("MinIO 连接已恢复，将重试所有待处理的上传任务...")
        self._fire_reconnect_callbacks()
        return True

    def start_reconnect_thread(self):
        """启动后台守护线程，定期尝试重连 MinIO。"""
        reconnect_thread = threading.Thread(target=self._reconnect_loop, daemon=True)
        reconnect_thread.start()
        logger.info("MinIO 后台自动重连线程已启动。")

    def _reconnect_loop(self):
        """重连循环：启动后立即尝试一次，此后每 10 秒尝试一次。"""
        reconnect_interval = 10
        first_attempt = True
        while True:
            if not first_attempt:
                time.sleep(reconnect_interval)
            first_attempt = False
            if self.is_available:
                continue
            logger.info("后台线程检测到 MinIO 不可用，正在尝试重连...")
            self.try_connect()

    def upload_image_data(self, object_name, image_data):
        """将内存中的图片二进制数据上传到 MinIO。"""
        with self._upload_lock:
            if not self.is_available:
                logger.warning("上传时发现 MinIO 未连接，尝试立即重连...")
                if not self.try_connect():
                    return False

            client = self.client
            if client is None:
                self._mark_unavailable()
                return False

            try:
                image_stream = io.BytesIO(image_data)
                image_size = len(image_data)
                result = client.put_object(
                    bucket_name=self.bucket_name,
                    object_name=object_name,
                    data=image_stream,
                    length=image_size,
                    content_type='image/jpeg'
                )
                logger.debug(f"成功上传到 MinIO: {result.object_name}")
                return True
            except Exception as exc:
                logger.error(f"上传到 MinIO 时发生错误: {exc}。将MinIO状态标记为不可用。")
                self._mark_unavailable()
                return False

    def upload_file_chunked(self, file_path, object_name, content_type='video/mp4',
                            max_retries=None, stop_event=None):
        """使用 fput_object 将文件上传到 MinIO。

        上传任务全局串行执行（同一时刻仅一个上传占用带宽），失败后永久重试，
        直到上传成功或收到停止信号，绝不因重试次数用尽而丢弃文件。

        Args:
            file_path: 本地文件路径
            object_name: MinIO 对象名称
            content_type: 内容类型
            max_retries: 最大重试次数；None（默认）表示无限重试直到成功。
            stop_event: 可选的 threading.Event，置位时中断重试并返回 False。

        Returns:
            True 上传成功，False 本地文件不存在/为空或收到停止信号
        """
        # 校验文件存在并获取大小
        try:
            file_size = os.path.getsize(file_path)
        except OSError as exc:
            logger.error(f"无法读取待上传文件: {file_path}, {exc}")
            return False

        if file_size == 0:
            logger.error(f"待上传文件为空，跳过: {file_path}")
            return False

        backoff = 2  # 初始退避秒数
        max_backoff = 30  # 退避上限秒数
        attempt = 0

        while True:
            if stop_event is not None and stop_event.is_set():
                logger.info(f"收到停止信号，中断上传重试: {file_path}")
                return False
            if max_retries is not None and attempt > max_retries:
                logger.error(
                    f"上传到 MinIO 失败（已达到配置的最大重试次数 {max_retries}）: {file_path}"
                )
                self._mark_unavailable()
                return False

            attempt += 1
            if attempt > 1:
                logger.info(f"第 {attempt} 次尝试上传（{file_path}）...")
            else:
                logger.info(
                    f"开始上传文件到 MinIO: {object_name} "
                    f"(大小 {file_size} 字节, 分片 {self.PART_SIZE // (1024 * 1024)}MiB, 串行上传)"
                )

            with self._upload_lock:
                try:
                    if not os.path.exists(file_path):
                        logger.error(f"待上传文件已不存在: {file_path}")
                        return False
                    if not self.is_available:
                        logger.warning("上传时发现 MinIO 未连接，尝试立即重连...")
                    if self.try_connect():
                        client = self.client
                        if client is None:
                            raise RuntimeError("MinIO 客户端未就绪")
                        result = client.fput_object(
                            bucket_name=self.bucket_name,
                            object_name=object_name,
                            file_path=file_path,
                            content_type=content_type,
                            part_size=self.PART_SIZE,
                            # SDK 默认 3 个分片并发上传，多条连接同时抢占窄上行链路
                            # 更容易触发发送阻塞超时；现场改为分片串行上传。
                            num_parallel_uploads=1,
                        )
                        logger.info(f"成功上传到 MinIO: {result.object_name} (大小 {file_size} 字节)")
                        return True
                    error_msg = "无法连接到 MinIO"
                except Exception as exc:
                    error_msg = str(exc)
                    if max_retries is not None and attempt > max_retries:
                        logger.error(
                            f"上传到 MinIO 时发生错误（已重试 {max_retries} 次）: "
                            f"{error_msg}。将MinIO状态标记为不可用。"
                        )
                    self._mark_unavailable()

            # 失败后释放上传锁再等待，避免阻塞其它上传任务；随后永久重试
            logger.warning(
                f"上传到 MinIO 失败（第 {attempt} 次尝试）: {error_msg}，"
                f"将在 {backoff} 秒后继续重试..."
            )
            if stop_event is not None:
                if stop_event.wait(backoff):
                    logger.info(f"收到停止信号，中断上传重试: {file_path}")
                    return False
            else:
                time.sleep(backoff)
            backoff = min(backoff * 2, max_backoff)

    def get_object_url(self, object_name):
        """获取 MinIO 对象的完整 URL。MinIO 不可用时仍返回构造的 URL 但记录警告。"""
        if not object_name:
            return ""
        if not self.is_available:
            logger.warning(
                f"MinIO 当前不可用，为对象 '{object_name}' 生成的 URL 指向的文件可能不存在。"
            )
        base = self.base_url
        if not base:
            base = f"http://{self.config['endpoint']}/{self.config['bucket_name']}"
        return f"{base}/{object_name}"

