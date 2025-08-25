# xfyun_asr.py
import websocket, hashlib, base64, hmac, json, time, ssl
from urllib.parse import urlencode, quote
from wsgiref.handlers import format_date_time
from datetime import datetime
from time import mktime
import threading, os
import wave

STATUS_FIRST_FRAME = 0
STATUS_CONTINUE_FRAME = 1
STATUS_LAST_FRAME = 2

XFYUN_APPID    = os.getenv("XFYUN_APPID")
XFYUN_APIKEY   = os.getenv("XFYUN_APIKEY")
XFYUN_APISECRET= os.getenv("XFYUN_APISECRET")

# ====== 新增：流式转写类 ======
class XFYunASRStream:
    def __init__(self):
        self.ws = None
        self.partial_text = ""
        self.final_text = ""
        self.closed = False

    def create_url(self):
        url = "wss://iat-api.xfyun.cn/v2/iat"
        now = datetime.utcnow()
        date = format_date_time(mktime(now.timetuple()))
        signature_origin = f"host: iat-api.xfyun.cn\ndate: {date}\nGET /v2/iat HTTP/1.1"
        signature_sha = hmac.new(XFYUN_APISECRET.encode('utf-8'),
                                 signature_origin.encode('utf-8'),
                                 digestmod=hashlib.sha256).digest()
        signature = base64.b64encode(signature_sha).decode('utf-8')
        auth_origin = f'api_key="{XFYUN_APIKEY}", algorithm="hmac-sha256", headers="host date request-line", signature="{signature}"'
        authorization = base64.b64encode(auth_origin.encode('utf-8')).decode('utf-8')
        v = {"authorization": authorization, "date": date, "host": "iat-api.xfyun.cn"}
        return url + '?' + urlencode(v)

    def _on_message(self, ws, message):
        data = json.loads(message)
        if data.get("code") != 0:
            print("ASR错误:", data)
            return
        result = data["data"]["result"]
        # 拼接识别结果
        text = "".join([w["cw"][0]["w"] for w in result["ws"]])
        if result.get("pgs") == "apd":  # 追加
            self.final_text += text
        elif result.get("pgs") == "rpl":  # 替换
            # 替换前面部分（简化处理：直接追加）
            self.final_text += text
        else:
            self.partial_text = self.final_text + text
        print("[实时结果]", self.partial_text)

    def _on_error(self, ws, error):
        print("ASR WebSocket错误:", error)

    def _on_close(self, ws, *args):
        print("ASR连接关闭")
        self.closed = True

    def _on_open(self, ws):
        print("ASR连接建立成功")

    def start(self):
        wsUrl = self.create_url()
        self.ws = websocket.WebSocketApp(wsUrl,
                                         on_message=self._on_message,
                                         on_error=self._on_error,
                                         on_close=self._on_close)
        self.ws.on_open = self._on_open
        threading.Thread(target=self.ws.run_forever,
                         kwargs={"sslopt": {"cert_reqs": ssl.CERT_NONE}}).start()
        time.sleep(1)  # 等待连接建立

    def send_audio(self, audio_bytes: bytes, status: int):
        frame = {
            "common": {"app_id": XFYUN_APPID},
            "business": {"language": "zh_cn", "domain": "iat", "accent": "mandarin", "dwa": "wpgs"},
            "data": {
                "status": status,
                "format": "audio/L16;rate=16000",
                "encoding": "raw",
                "audio": base64.b64encode(audio_bytes).decode('utf-8')
            }
        }
        self.ws.send(json.dumps(frame))

    def stop(self):
        if self.ws:
            self.ws.close()
        return self.final_text or self.partial_text

def asr_transcribe_file(audio_file_path: str) -> str:
    """
    使用科大讯飞 IAT WebSocket 接口对本地 WAV 文件进行转写。
    要求输入文件为 16kHz, 单声道, 16-bit PCM 的 WAV（app.py 已转换）。
    """
    try:
        if not XFYUN_APPID or not XFYUN_APIKEY or not XFYUN_APISECRET:
            return "配置缺失：未设置XFYUN_APPID/APIKEY/APISECRET"

        print(f"[ASR] 读取音频: {audio_file_path}")
        with wave.open(audio_file_path, 'rb') as wf:
            nchannels = wf.getnchannels()
            sampwidth = wf.getsampwidth()
            framerate = wf.getframerate()

            if nchannels != 1 or sampwidth != 2 or framerate != 16000:
                print(f"[ASR] 警告：音频参数非期望(1ch,16k,16bit) -> ch={nchannels}, width={sampwidth}, rate={framerate}")

            stream = XFYunASRStream()
            stream.start()

            # 40ms一帧: 16000 * 2B * 0.04 = 1280 bytes
            frame_size_bytes = 1280

            # 发送首帧/中帧/末帧
            audio_bytes = wf.readframes(frame_size_bytes // sampwidth)
            if audio_bytes:
                stream.send_audio(audio_bytes, STATUS_FIRST_FRAME)

            while True:
                audio_bytes = wf.readframes(frame_size_bytes // sampwidth)
                if not audio_bytes:
                    break
                stream.send_audio(audio_bytes, STATUS_CONTINUE_FRAME)

            # 末帧（发送空数据通知结束更稳妥）
            stream.send_audio(b"", STATUS_LAST_FRAME)

            # 等待服务器返回并关闭，最多等待15秒
            max_wait_seconds = 15
            start_ts = time.time()
            while not stream.closed and (time.time() - start_ts) < max_wait_seconds:
                time.sleep(0.1)

            final_text = stream.stop()
            return final_text or ""

    except Exception as e:
        print(f"ASR转写失败: {e}")
        return ""
