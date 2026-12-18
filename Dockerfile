FROM python:3.10-slim

# Chrome(Selenium用)・ffmpeg・必要ツールのインストール
RUN apt-get update && apt-get install -y \
    wget \
    gnupg \
    curl \
    unzip \
    ffmpeg \
    && mkdir -p /etc/apt/keyrings \
    && wget -q -O - https://dl-ssl.google.com/linux/linux_signing_key.pub | gpg --dearmor -o /etc/apt/keyrings/google-chrome.gpg \
    && echo "deb [arch=amd64 signed-by=/etc/apt/keyrings/google-chrome.gpg] http://dl.google.com/linux/chrome/deb/ stable main" > /etc/apt/sources.list.d/google-chrome.list \
    && apt-get update \
    && apt-get install -y google-chrome-stable \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY . .

# 依存ライブラリのインストール
RUN pip install --no-cache-dir -r requirements.txt uvicorn gunicorn

# ワーカーは1つ固定(ジョブ情報をメモリ上で共有するため)
# --timeout 0: 長時間のダウンロードでワーカーが強制終了されないようにする
# Renderが渡すPORTで待ち受ける(未設定なら10000)
CMD ["sh", "-c", "gunicorn -w 1 -k uvicorn.workers.UvicornWorker --timeout 0 --bind 0.0.0.0:${PORT:-10000} main:app"]
