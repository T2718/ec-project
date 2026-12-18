# ec_video_helper_v6.py
#
# v5からの機能の差分 (v6):
#   1. 【重要な不具合修正】v5は画面のJavaScriptに構文エラーがあり、ボタンを押しても何も動かなかった。
#      (ログ表示用の改行 '\\n' がPythonの文字列として解釈され、JSの文字列が壊れていた)
#      v6で修正済み。他の機能はv5と同じ。
#
# v5の差分:
#   1. yt-dlp取得を「URL固定+自前の再開ダウンロード」方式に変更 (破損の根本対策)。
#      v4まではyt-dlpが再試行のたびにURLを取り直しており、CDN側で別のエンコード/別のURLが返ると、
#      続きを繋いだ「継ぎ目」で動画が壊れていた。v5ではyt-dlpは「直接URLの取得」だけに使い、
#      ダウンロード本体は同じURLに対してRange+If-Range+ETag+サイズ検証付きで再開する。
#      URLが期限切れ(403/410等)になったら取り直し、サイズ/ETagが前回と違えば破棄して最初からやり直す。
#      HLS(m3u8)など直接URLでない場合は従来のyt-dlp(CLI)にフォールバック。
#   2. 検証用メタ情報(.meta)を保存。サーバー再起動後の再開時も整合性を検証。検証できない途中ファイルは破棄。
#   3. 画面に直近の動作ログ(再試行の理由など)を表示。止まった原因が画面で分かる。
#   4. 保存ファイル名を v5_ 付きに変更 (v4以前の壊れた可能性のある途中/完了ファイルを再利用しない)。
#
# v4の差分:
#   手動解析のジョブ化(SSE全廃) / 画面にバージョン表示 / no-store / 通信エラー原因の表示 / tracebackログ
#
# v3の差分:
#   自作(直接URL)DLのジョブ化(Range自動再開) / 押し直し不要の自動再開(localStorage) /
#   yt-dlp 30回再試行・停止検知 / 破損防止(Range位置検証)
#
# v2の差分:
#   yt-dlpのバックグラウンドジョブ化 / 進捗ポーリング / 同URL再押しで再接続 / 自動再試行 / readline上限拡張
#
# v1の差分:
#   Quartのタイムアウト無効化 / stderr統合 / SSEハートビート / yt-dlpオプション追加 /
#   Range対応 / パストラバーサル対策 / Seleniumタイムアウト / 進捗の間引き

import os
import re
import ast
import json
import time
import hashlib
import traceback
import pathlib
import itertools
import asyncio
from urllib.parse import urlparse, quote, unquote
from quart import Quart, request, render_template_string, Response, stream_with_context
import httpx
import aiofiles
from bs4 import BeautifulSoup

# Selenium関連
from selenium import webdriver
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.chrome.service import Service
from webdriver_manager.chrome import ChromeDriverManager

app = Quart(__name__)

# [v1] 長時間のストリーミング応答が60秒で切られないようにする
app.config['RESPONSE_TIMEOUT'] = None
app.config['BODY_TIMEOUT'] = None

# ダウンロード保存用ディレクトリ (yt-dlp用)
DOWNLOAD_DIR = pathlib.Path("./downloads")
DOWNLOAD_DIR.mkdir(exist_ok=True)

siteList = {
    'zozovideo.com': {'name': 'zozo', 'code': 0},
    'jp.spankbang.com': {'name': 'spank', 'code': 1}
}

# 直接ダウンロードを許可する一般的な動画拡張子
VIDEO_EXTENSIONS = ('.mp4', '.m4v', '.webm', '.ogv', '.mov', '.avi', '.m3u8')

FETCH_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
}

HEARTBEAT_SEC = 15


def sse(event_type, **kwargs):
    payload = {"type": event_type, **kwargs}
    return f'data: {json.dumps(payload, ensure_ascii=False)}\n\n'


def sse_response(generator):
    """[v1] SSE用レスポンス。タイムアウトを無効化する。"""
    headers = {
        "Content-Type": "text/event-stream",
        "Cache-Control": "no-cache",
        "Connection": "keep-alive",
        "X-Accel-Buffering": "no",
    }
    resp = Response(generator, headers=headers)
    resp.timeout = None
    return resp


# --- Selenium・手動解析関連 (main 3 ベース) ---

def get_headless_driver():
    chrome_options = Options()
    chrome_options.add_argument('--headless')
    chrome_options.add_argument('--no-sandbox')
    chrome_options.add_argument('--disable-dev-shm-usage')
    chrome_options.add_argument('--disable-gpu')
    chrome_options.add_argument('--user-agent=Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36')

    service = Service(ChromeDriverManager().install())
    driver = webdriver.Chrome(service=service, options=chrome_options)
    driver.set_page_load_timeout(120)  # [v1]
    return driver


async def getBySeleniumAsync(url, queue):
    await queue.put("⚙️ ヘッドレスChromeを起動中...")
    loop = asyncio.get_event_loop()
    driver = await loop.run_in_executor(None, get_headless_driver)

    try:
        await queue.put(f"🌐 ターゲットサイトに接続中: {url}")
        await loop.run_in_executor(None, driver.get, url)

        await queue.put("📄 ページのレンダリング完了。HTMLを抽出しています...")
        html = await loop.run_in_executor(None, lambda: driver.page_source)
    finally:
        await queue.put("🧹 ブラウザを安全に閉じています...")
        await loop.run_in_executor(None, driver.quit)
    return html


def getZozo(soup):
    result = {'title': 'Unknown', 'status': [], 'information': {}}
    video = soup.find(id='video')
    if not video:
        result['status'].append("Not found Video")
    else:
        result['poster_url'] = video.get('poster', '')
        source = video.find('source')
        if source:
            result['video_url'] = source.get('src', '')

    information = soup.find('div', {'class': 'information_box'})
    if information:
        for li in information.select('ul li'):
            key = li.select_one('.information-left')
            value = li.select_one('.information-right')
            if key and value:
                key_text = key.get_text(" ", strip=True).replace("：", "")
                value_text = value.get_text(" ", strip=True)
                result['information'][key_text] = value_text
                if key_text == 'タイトル':
                    result['title'] = value_text
    return result


def getSpank(soup):
    result = {'title': 'Unknown', 'status': [], 'information': {}}
    main = soup.find('main')
    if not main:
        result['status'].append("Not found 'main' tag")
        return result
    script = main.find('script')
    if script:
        urls_re = re.search(r'var stream_data = ({[^\n]+})', script.prettify())
        if urls_re:
            try:
                urls = ast.literal_eval(urls_re.group(1).strip())
                if 'main' in urls and urls['main']:
                    result['video_url'] = urls['main'][0]
                if 'cover_image' in urls:
                    result['poster_url'] = urls['cover_image']
            except Exception:
                result['status'].append("Can't parse stream_data")
    video = soup.find(id='video')
    if video and video.find('h1'):
        result['title'] = video.find('h1').text.strip()
    return result


# --- HTML階層ツリー変換 (main 3 開発パネル用) ---

def _attrs_to_dict(node):
    attrs = {}
    for k, v in (node.attrs or {}).items():
        if isinstance(v, list):
            v = ' '.join(v)
        attrs[k] = v
    return attrs


def parse_html_to_tree(html_text):
    soup = BeautifulSoup(html_text, 'html.parser')
    counter = itertools.count(0)

    def build(node):
        if not hasattr(node, 'name') or node.name is None:
            return None
        node_id = next(counter)
        own_text_parts = []
        children = []
        for child in node.children:
            if isinstance(child, str):
                t = child.strip()
                if t:
                    own_text_parts.append(t)
            else:
                built = build(child)
                if built:
                    children.append(built)
        return {
            'id': node_id,
            'tag': node.name,
            'attrs': _attrs_to_dict(node),
            'text': ' '.join(own_text_parts)[:300],
            'children': children,
        }

    root_children = []
    for child in soup.children:
        if not isinstance(child, str):
            built = build(child)
            if built:
                root_children.append(built)

    return {'id': -1, 'tag': '#document', 'attrs': {}, 'text': '', 'children': root_children}


def find_selector_ids(html_text, selector):
    soup = BeautifulSoup(html_text, 'html.parser')
    counter = itertools.count(0)

    matched_objs = set()
    for el in soup.select(selector):
        matched_objs.add(id(el))

    matched_ids = []

    def walk(node):
        if not hasattr(node, 'name') or node.name is None:
            return
        node_id = next(counter)
        if id(node) in matched_objs:
            matched_ids.append(node_id)
        for child in node.children:
            if not isinstance(child, str):
                walk(child)

    for child in soup.children:
        if not isinstance(child, str):
            walk(child)

    return matched_ids


# --- 統合 WEB UI テンプレート ---
HTML_TEMPLATE = """
<!DOCTYPE html>
<html lang="ja">
  <head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>EC Video Helper v6</title>
    <style>
      body {
        font-family: Arial, sans-serif;
        max-width: 650px;
        margin: 40px auto;
        padding: 20px;
        background: #f9f9f9;
      }
      .card {
        background: white;
        padding: 20px;
        border-radius: 8px;
        box-shadow: 0 2px 4px rgba(0, 0, 0, 0.1);
        margin-top: 20px;
      }
      input[type="text"] {
        width: 100%;
        padding: 10px;
        box-sizing: border-box;
        margin-bottom: 10px;
        border: 1px solid #ccc;
        border-radius: 4px;
      }
      .btn-group {
        display: flex;
        gap: 10px;
      }
      button {
        background: #007bff;
        color: white;
        border: none;
        padding: 10px 20px;
        border-radius: 4px;
        cursor: pointer;
        width: 100%;
        font-size: 15px;
      }
      button:hover { background: #0056b3; }
      button.secondary { background: #6c757d; }
      button.secondary:hover { background: #5a6268; }
      .download-btn {
        background: #28a745;
        margin-top: 15px;
        display: inline-block;
        text-align: center;
        text-decoration: none;
        color: white;
        padding: 12px;
        border-radius: 4px;
        width: 100%;
        box-sizing: border-box;
        font-weight: bold;
      }
      .download-btn:hover { background: #218838; }
      #progress-box {
        display: none;
        background: #e9ecef;
        border-left: 4px solid #007bff;
        padding: 12px;
        margin-top: 20px;
        border-radius: 4px;
        font-size: 14px;
        color: #495057;
        white-space: pre-wrap;
      }
      #result-container { margin-top: 20px; }
      video {
        width: 100%;
        border-radius: 8px;
        margin-top: 10px;
        background: #000;
      }
      table {
        width: 100%;
        border-collapse: collapse;
        margin-top: 10px;
      }
      th, td {
        border: 1px solid #ddd;
        padding: 8px;
        text-align: left;
      }
      th { background: #f2f2f2; }

      /* ===== 開発パネル ===== */
      #dev-btn {
        position: fixed;
        top: 10px;
        left: 10px;
        z-index: 2000;
        width: auto;
        padding: 8px 14px;
        background: #343a40;
        font-size: 14px;
        border-radius: 4px;
      }
      #dev-btn:hover { background: #23272b; }
      #dev-panel {
        display: none;
        position: fixed;
        top: 0; left: 0; right: 0; bottom: 0;
        background: rgba(0, 0, 0, 0.5);
        z-index: 3000;
        align-items: center;
        justify-content: center;
      }
      .dev-panel-inner {
        background: #fff;
        width: 95%; height: 90%;
        max-width: 1100px;
        border-radius: 8px;
        display: flex;
        flex-direction: column;
        overflow: hidden;
      }
      .dev-header {
        display: flex;
        gap: 8px;
        padding: 12px;
        border-bottom: 1px solid #ddd;
        align-items: center;
      }
      .dev-header input[type="text"] { flex: 1; margin: 0; }
      .dev-header button { width: auto; padding: 8px 14px; white-space: nowrap; }
      .dev-close-btn { background: #6c757d; }
      .dev-close-btn:hover { background: #545b62; }
      .dev-status { padding: 4px 12px; font-size: 13px; color: #555; min-height: 20px; }
      .dev-search-bar {
        display: flex;
        gap: 8px;
        padding: 8px 12px;
        border-bottom: 1px solid #ddd;
        align-items: center;
        flex-wrap: wrap;
      }
      .dev-search-bar select { padding: 6px; border-radius: 4px; border: 1px solid #ccc; }
      .dev-search-bar input[type="text"] { flex: 1; min-width: 150px; margin: 0; padding: 6px; }
      .dev-search-bar button { width: auto; padding: 6px 12px; font-size: 13px; }
      #search-counter { font-size: 13px; color: #333; min-width: 60px; text-align: center; }
      .tree-container {
        flex: 1;
        overflow: auto;
        padding: 10px 14px;
        font-family: "Consolas", "Menlo", monospace;
        font-size: 13px;
        background: #fafafa;
      }
      .tree-node { margin-left: 16px; }
      .tree-node:first-child { margin-left: 0; }
      .node-line {
        cursor: pointer;
        padding: 1px 4px;
        border-radius: 3px;
        white-space: pre-wrap;
        word-break: break-all;
      }
      .node-line:hover { background: #eef2f7; }
      .toggle { display: inline-block; width: 14px; color: #888; }
      .tag-open { color: #0b5394; }
      .attr-name { color: #a52a2a; }
      .attr-value { color: #1a7a1a; }
      .node-text { color: #333; margin-left: 6px; }
      .children { margin-left: 4px; border-left: 1px dashed #ccc; padding-left: 6px; }
      .hl-line { background: #fff3a0 !important; }
      .active-match { outline: 2px solid #ff6600; background: #ffd580 !important; }
    </style>
  </head>
  <body>
    <button id="dev-btn" type="button" onclick="openDevPanel()">🛠 開発</button>

    <div id="dev-panel">
      <div class="dev-panel-inner">
        <div class="dev-header">
          <input type="text" id="dev-url-input" placeholder="解析したいURLを入力">
          <button type="button" onclick="fetchInspect()">取得</button>
          <button type="button" class="dev-close-btn" onclick="closeDevPanel()">✕ 閉じる</button>
        </div>
        <div id="dev-status" class="dev-status"></div>

        <div class="dev-search-bar">
          <select id="search-mode">
            <option value="tag">タグ名</option>
            <option value="text">文字列</option>
            <option value="selector">CSSクエリ</option>
          </select>
          <input type="text" id="search-input" placeholder="検索キーワード / セレクタ (例: div.title, #video)" onkeydown="if(event.key==='Enter'){ runSearch(); }">
          <button type="button" onclick="runSearch()">検索</button>
          <button type="button" onclick="gotoMatch(matchIndex - 1)">◀ 前へ</button>
          <span id="search-counter">0 / 0</span>
          <button type="button" onclick="gotoMatch(matchIndex + 1)">次へ ▶</button>
        </div>

        <div id="tree-container" class="tree-container"></div>
      </div>
    </div>

    <h2>🎬 EC動画解析 & ダウンロード <small style="font-size: 12px; color: #888;">v6</small></h2>
    <div>
      <input type="text" id="url-input" placeholder="動画のURLを入力（zozo / spankbang / 直接動画URL）" required>
      <div class="btn-group">
        <button type="button" id="start-btn">🔍 手動解析 (main 3)</button>
        <button type="button" id="ytdlp-btn" class="secondary">⚡ yt-dlp 取得 (main 4)</button>
      </div>
    </div>

    <div id="progress-box">⏳ 進捗ステータス待ち...</div>
    <div id="result-container"></div>

    <script>
      let currentEventSource = null;
      let finished = false;

      // ===================== 手動解析 (main 3) =====================
      document.getElementById('start-btn').addEventListener('click', function () {
        const url = document.getElementById('url-input').value.trim();
        if (!url) return alert('URLを入力してください');
        runJob('analyze', url);
      });

      function renderManualResult(data, originalUrl) {
        window.pendingDirectUrl = data.video_url || '';
        let infoRows = '';
        if (data.information) {
          for (const [k, v] of Object.entries(data.information)) {
            infoRows += `<tr><th>${k}</th><td>${v}</td></tr>`;
          }
        }

        let html = `
          <div class="card">
            <h3>🎵 ${data.title || 'タイトル不明'}</h3>
            ${infoRows ? `<h4>📋 作品情報</h4><table>${infoRows}</table>` : ''}
            <h4>🔗 リンク</h4>
            <p>・元ページ: <a href="${originalUrl}" target="_blank">${originalUrl}</a></p>
        `;

        if (data.video_url) {
          html += `
            <p>・直接動画: <a href="${data.video_url}" target="_blank">ブラウザで動画を開く</a></p>
            <button type="button" class="download-btn" onclick="downloadDirect(window.pendingDirectUrl)">📥 この動画をダウンロード (自動で最後まで取得)</button>
          `;
        } else {
          html += `<p style="color: orange;">⚠️ 動画URLの解析に失敗したか、ページ内に見つかりませんでした。</p>`;
        }

        html += `</div>`;
        document.getElementById('result-container').innerHTML = html;
      }

      // ===================== yt-dlp 取得 (main 4) =====================
      document.getElementById('ytdlp-btn').addEventListener('click', function () {
        const url = document.getElementById('url-input').value.trim();
        if (!url) return alert('URLを入力してください');
        downloadWithYtdlp(url);
      });

      let pollToken = 0;
      const ACTIVE_JOB_KEY = 'ec_active_job';

      function sleep(ms) { return new Promise(resolve => setTimeout(resolve, ms)); }

      function saveActiveJob(kind, url) {
        try { localStorage.setItem(ACTIVE_JOB_KEY, JSON.stringify({ kind: kind, url: url })); } catch (e) {}
      }

      function clearActiveJob() {
        try { localStorage.removeItem(ACTIVE_JOB_KEY); } catch (e) {}
      }

      function downloadWithYtdlp(targetUrl) { return runJob('ytdlp', targetUrl); }
      function downloadDirect(targetUrl) { return runJob('direct', targetUrl); }

      async function startJob(kind, targetUrl) {
        let endpoint = '/yt-dlp/start?url=';
        if (kind === 'direct') endpoint = '/direct/start?video_url=';
        if (kind === 'analyze') endpoint = '/analyze/start?url=';
        const res = await fetch(endpoint + encodeURIComponent(targetUrl));
        return await res.json();
      }

      // ジョブ実行: 通信エラー・サーバー再起動があっても、完了またはエラー確定まで自動で再接続・再開する
      async function runJob(kind, targetUrl) {
        if (!targetUrl) return alert('URLを入力してください');
        if (currentEventSource) currentEventSource.close();
        const myToken = ++pollToken;
        const persist = kind !== 'analyze';

        const progressBox = document.getElementById('progress-box');
        const resultContainer = document.getElementById('result-container');
        progressBox.style.display = 'block';
        progressBox.innerText = '🚀 ジョブを開始しています...';
        resultContainer.innerHTML = '';
        if (persist) saveActiveJob(kind, targetUrl);

        const showError = (message) => {
          if (persist) clearActiveJob();
          progressBox.style.display = 'none';
          resultContainer.innerHTML = `<div class="card" style="color: red; white-space: pre-wrap;">❌ ${escapeHtml(message || 'エラー')}</div>`;
        };

        let jobId = null;
        let failCount = 0;

        while (myToken === pollToken) {
          try {
            if (!jobId) {
              const started = await startJob(kind, targetUrl);
              if (!started.ok) { showError(started.message); return; }
              jobId = started.job;
            }

            const res = await fetch('/yt-dlp/status?job=' + encodeURIComponent(jobId));
            if (res.status === 404) {
              // サーバー再起動などでジョブが消えた → 自動で再開 (.partから続きを取得)
              jobId = null;
              progressBox.innerText = '🔄 サーバーが再起動したため、続きから自動再開します...';
              await sleep(2000);
              continue;
            }
            if (!res.ok) {
              throw new Error('HTTP ' + res.status);
            }
            const data = await res.json();
            failCount = 0;

            if (data.status === 'running') {
              progressBox.innerText = data.progress + (data.log && data.log.length ? '\\n' + data.log.join('\\n') : '');
            } else if (data.status === 'done') {
              if (persist) clearActiveJob();
              if (kind === 'analyze') {
                progressBox.innerText = '✅ 解析が完了しました！';
                renderManualResult(data.result, targetUrl);
              } else {
                progressBox.innerText = '✅ サーバー上の処理が完了しました！即時ダウンロードできます。';
                renderCompletedVideo(data.file_url, data.stream_url, targetUrl);
              }
              return;
            } else if (data.status === 'error') {
              showError('失敗: ' + (data.error || '') + (data.log && data.log.length ? '\\n' + data.log.join('\\n') : ''));
              return;
            }
          } catch (e) {
            failCount++;
            const reason = (e && e.message) ? e.message : String(e);
            progressBox.innerText = `🔄 通信が切れました。再接続中... (${failCount}) [${reason}]\n※サーバー側の処理は継続中です`;
          }
          await sleep(1500);
        }
      }

      // ページ再読み込み後も、実行中だったジョブを自動で再開する
      window.addEventListener('load', function () {
        try {
          const saved = JSON.parse(localStorage.getItem(ACTIVE_JOB_KEY) || 'null');
          if (saved && saved.url) {
            document.getElementById('url-input').value = saved.url;
            runJob(saved.kind, saved.url);
          }
        } catch (e) {}
      });

      function renderCompletedVideo(fileUrl, streamUrl, originalUrl) {
        let html = `
          <div class="card">
            <h3>🎬 yt-dlp 取得完了動画</h3>
            <video controls autoplay src="${streamUrl}"></video>
            <p style="margin-top:10px;">・元ページ: <a href="${originalUrl}" target="_blank">${originalUrl}</a></p>
            <a class="download-btn" href="${fileUrl}">📥 すぐに保存（ワンクリックダウンロード）</a>
          </div>
        `;
        document.getElementById('result-container').innerHTML = html;
      }

      // ===================== 開発パネル機能 (main 3) =====================
      let currentTree = null;
      let currentHtml = '';
      let idParentMap = {};
      let idNodeMap = {};
      let matches = [];
      let matchIndex = -1;

      function openDevPanel() { document.getElementById('dev-panel').style.display = 'flex'; }
      function closeDevPanel() { document.getElementById('dev-panel').style.display = 'none'; }

      function escapeHtml(str) {
        return String(str).replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;').replaceAll('"', '&quot;');
      }

      function renderAttrs(attrs) {
        return Object.entries(attrs)
          .map(([k, v]) => ` <span class="attr-name">${escapeHtml(k)}</span>=<span class="attr-value">"${escapeHtml(v)}"</span>`)
          .join('');
      }

      function renderNode(node) {
        const hasChildren = node.children.length > 0;
        const toggleChar = hasChildren ? '▶' : ' ';
        const attrsHtml = renderAttrs(node.attrs);
        const textHtml = node.text ? `<span class="node-text">${escapeHtml(node.text)}</span>` : '';
        const childrenHtml = node.children.map(renderNode).join('');
        return `
          <div class="tree-node" id="node-${node.id}">
            <div class="node-line" onclick="toggleNode(event)">
              <span class="toggle">${toggleChar}</span>
              <span class="tag-open">&lt;${escapeHtml(node.tag)}${attrsHtml}&gt;</span>
              ${textHtml}
            </div>
            <div class="children" style="display:none;">${childrenHtml}</div>
          </div>`;
      }

      function toggleNode(event) {
        event.stopPropagation();
        const line = event.currentTarget;
        const wrapper = line.parentElement;
        const childrenBox = wrapper.querySelector(':scope > .children');
        const toggle = line.querySelector('.toggle');
        if (!childrenBox || childrenBox.children.length === 0) return;
        const isOpen = childrenBox.style.display !== 'none';
        childrenBox.style.display = isOpen ? 'none' : 'block';
        if (toggle.textContent.trim()) { toggle.textContent = isOpen ? '▶' : '▼'; }
      }

      function buildMaps(node, parentId) {
        idNodeMap[node.id] = node;
        idParentMap[node.id] = parentId;
        node.children.forEach(c => buildMaps(c, node.id));
      }

      async function fetchInspect() {
        const url = document.getElementById('dev-url-input').value.trim();
        const statusEl = document.getElementById('dev-status');
        const treeContainer = document.getElementById('tree-container');
        if (!url) return alert('URLを入力してください');

        statusEl.textContent = '⏳ 取得中...';
        treeContainer.innerHTML = '';
        matches = []; matchIndex = -1;
        idParentMap = {}; idNodeMap = {};
        updateCounter();

        try {
          const res = await fetch('/inspect/fetch?url=' + encodeURIComponent(url));
          const data = await res.json();
          if (!data.ok) {
            statusEl.textContent = '❌ ' + data.message;
            return;
          }
          currentTree = data.tree;
          currentHtml = data.html;
          currentTree.children.forEach(c => buildMaps(c, -1));
          treeContainer.innerHTML = currentTree.children.map(renderNode).join('');
          statusEl.textContent = '✅ 取得完了（要素数: ' + Object.keys(idNodeMap).length + '）';
        } catch (e) {
          statusEl.textContent = '❌ 通信エラー: ' + e;
        }
      }

      function nodeMatchesTag(node, q) { return node.tag.toLowerCase() === q.toLowerCase(); }
      function nodeMatchesText(node, q) {
        const ql = q.toLowerCase();
        if (node.tag.toLowerCase().includes(ql)) return true;
        if (node.text && node.text.toLowerCase().includes(ql)) return true;
        for (const k in node.attrs) {
          if (k.toLowerCase().includes(ql) || String(node.attrs[k]).toLowerCase().includes(ql)) return true;
        }
        return false;
      }

      function collectMatches(node, predicate, out) {
        if (predicate(node)) out.push(node.id);
        node.children.forEach(c => collectMatches(c, predicate, out));
      }

      async function queryBySelector(selector) {
        try {
          const res = await fetch('/inspect/query', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ html: currentHtml, selector: selector })
          });
          const data = await res.json();
          if (!data.ok) { alert(data.message || 'クエリエラー'); return []; }
          return data.matched_ids;
        } catch (e) {
          alert('クエリ通信エラー: ' + e);
          return [];
        }
      }

      function clearHighlights() {
        document.querySelectorAll('.hl-line').forEach(el => el.classList.remove('hl-line'));
        document.querySelectorAll('.active-match').forEach(el => el.classList.remove('active-match'));
      }

      function updateCounter() {
        const el = document.getElementById('search-counter');
        el.textContent = matches.length === 0 ? '0 / 0' : (matchIndex + 1) + ' / ' + matches.length;
      }

      async function runSearch() {
        if (!currentTree) return alert('先にURLを取得してください');
        const mode = document.getElementById('search-mode').value;
        const q = document.getElementById('search-input').value.trim();

        clearHighlights();
        matches = []; matchIndex = -1;
        if (!q) { updateCounter(); return; }

        let ids = [];
        if (mode === 'tag') collectMatches(currentTree, n => nodeMatchesTag(n, q), ids);
        else if (mode === 'text') collectMatches(currentTree, n => nodeMatchesText(n, q), ids);
        else if (mode === 'selector') ids = await queryBySelector(q);

        matches = ids;
        matches.forEach(id => {
          const line = document.querySelector('#node-' + id + ' > .node-line');
          if (line) line.classList.add('hl-line');
        });

        updateCounter();
        if (matches.length > 0) gotoMatch(0);
      }

      function gotoMatch(i) {
        if (matches.length === 0) return;
        const prevActive = document.querySelector('.active-match');
        if (prevActive) prevActive.classList.remove('active-match');

        matchIndex = ((i % matches.length) + matches.length) % matches.length;
        const id = matches[matchIndex];

        let pid = idParentMap[id];
        while (pid !== undefined && pid !== -1) {
          const parentEl = document.getElementById('node-' + pid);
          if (parentEl) {
            const childrenBox = parentEl.querySelector(':scope > .children');
            const toggle = parentEl.querySelector(':scope > .node-line > .toggle');
            if (childrenBox) childrenBox.style.display = 'block';
            if (toggle && toggle.textContent === '▶') toggle.textContent = '▼';
          }
          pid = idParentMap[pid];
        }

        const line = document.querySelector('#node-' + id + ' > .node-line');
        if (line) {
          line.classList.add('active-match');
          line.scrollIntoView({ behavior: 'smooth', block: 'center' });
        }
        updateCounter();
      }
    </script>
  </body>
</html>
"""


@app.route('/')
async def index():
    html = await render_template_string(HTML_TEMPLATE)
    return Response(html, headers={
        "Content-Type": "text/html; charset=utf-8",
        "Cache-Control": "no-store",
    })


# --- 開発パネル用エンドポイント (main 3) ---

@app.route('/inspect/fetch')
async def inspect_fetch():
    url = request.args.get('url', '').strip()
    if not url:
        return {'ok': False, 'message': 'URLが空です'}, 400
    if not re.match(r'^https?://', url):
        return {'ok': False, 'message': '不正なURLです（http/httpsのみ対応）'}, 400

    timeout = httpx.Timeout(connect=15.0, read=30.0, write=30.0, pool=15.0)

    try:
        async with httpx.AsyncClient(timeout=timeout, follow_redirects=True) as client:
            r = await client.get(url, headers=FETCH_HEADERS)
            r.raise_for_status()
            html_text = r.text
    except httpx.ConnectError as e:
        return {'ok': False, 'message': f'接続失敗: {e}'}, 502
    except httpx.HTTPStatusError as e:
        return {'ok': False, 'message': f'サーバーがエラーを返しました: {e.response.status_code}'}, 502
    except Exception as e:
        return {'ok': False, 'message': f'取得エラー: {e}'}, 500

    tree = parse_html_to_tree(html_text)
    return {'ok': True, 'html': html_text, 'tree': tree}


@app.route('/inspect/query', methods=['POST'])
async def inspect_query():
    data = await request.get_json(silent=True) or {}
    html_text = data.get('html', '')
    selector = (data.get('selector') or '').strip()

    if not html_text or not selector:
        return {'ok': False, 'message': 'htmlまたはselectorが空です'}, 400

    try:
        matched_ids = find_selector_ids(html_text, selector)
    except Exception as e:
        return {'ok': False, 'message': f'セレクタが不正です: {e}'}, 400

    return {'ok': True, 'matched_ids': matched_ids}


# --- 動画手動解析 (main 3) : ジョブ方式 ---

class ProgressSink:
    """getBySeleniumAsync の進捗メッセージをジョブに書き込む"""

    def __init__(self, job):
        self.job = job

    async def put(self, msg):
        self.job['progress'] = msg


async def run_analyze_job(job):
    url = job['url']
    try:
        parsed_url = urlparse(url)
        site = siteList.get(parsed_url.netloc, {'name': 'other'})

        if parsed_url.path.lower().endswith(VIDEO_EXTENSIONS):
            filename = pathlib.Path(parsed_url.path).name or "direct_video.mp4"
            job['result'] = {
                'title': filename,
                'video_url': url,
                'information': {'ファイル名': filename, 'タイプ': '直接動画リンク'}
            }
            job['progress'] = "⚡ 直接動画URLを検出しました"
            job['status'] = 'done'
            return

        sink = ProgressSink(job)
        last_error = ''
        for attempt in range(1, 4):
            try:
                html_text = await getBySeleniumAsync(url, sink)
                job['progress'] = "🔍 解析用スープを作成中 (BeautifulSoup)..."
                soup = BeautifulSoup(html_text, 'html.parser')

                job['progress'] = "⚡ ターゲットデータを抽出中..."
                if site['name'] == 'zozo':
                    data = getZozo(soup)
                elif site['name'] == 'spank':
                    data = getSpank(soup)
                else:
                    data = {'title': 'Unknown', 'status': ['Unsupported site']}

                job['result'] = data
                job['status'] = 'done'
                return
            except Exception as e:
                last_error = str(e) or e.__class__.__name__
                traceback.print_exc()
                job['progress'] = f"⚠️ 解析に失敗したため再試行します ({attempt}/3)"
                await asyncio.sleep(3)

        job['status'] = 'error'
        job['error'] = f"解析に失敗しました: {last_error[:200]}"
    except Exception as e:
        traceback.print_exc()
        job['status'] = 'error'
        job['error'] = f"サーバー内部エラー: {e}"


@app.route('/analyze/start')
async def analyze_start():
    url = request.args.get('url', '').strip()
    if not url or not re.match(r'^https?://([^/]+)', url):
        return {'ok': False, 'message': '不正なURLです'}, 400
    key = start_job(job_key('analyze:' + url), url, run_analyze_job, kind='analyze')
    return {'ok': True, 'job': key}


# --- yt-dlp による取得ルート (main 4) ---

@app.route('/yt-dlp')
async def yt_dlp_route():
    url = request.args.get('url', '').strip()
    action = request.args.get('action', 'info').strip()

    async def generate_stream():
        if not url or not re.match(r'^https?://', url):
            yield sse("error", message="不正なURLです")
            return

        if action == 'info':
            yield sse("progress", message="🔍 yt-dlpでメタデータを抽出中...")
            cmd = ["yt-dlp", "-j", "--no-warnings", url]

            process = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE
            )
            stdout, stderr = await process.communicate()

            if process.returncode != 0:
                err_msg = stderr.decode('utf-8', errors='ignore')
                yield sse("error", message=f"yt-dlp解析エラー: {err_msg[:200]}")
                return

            try:
                info = json.loads(stdout.decode('utf-8'))
                result_data = {
                    'title': info.get('title', 'Unknown Title'),
                    'thumbnail': info.get('thumbnail', ''),
                    'webpage_url': info.get('webpage_url', url),
                    'information': {
                        'タイトル': info.get('title', 'Unknown'),
                        '投稿者': info.get('uploader', '不明'),
                        '再生時間': info.get('duration_string', '不明'),
                        'フォーマット': info.get('ext', 'mp4')
                    }
                }
                yield sse("success", data=result_data)
            except Exception as e:
                yield sse("error", message=f"JSON解析エラー: {e}")
            return

        else:
            yield sse("error", message="ダウンロードは /yt-dlp/start を使用してください")

    return sse_response(generate_stream())


# --- yt-dlp ダウンロードジョブ (v2) ---

JOBS = {}


def job_key(url):
    return hashlib.sha1(url.encode('utf-8')).hexdigest()[:16]


async def run_ytdlp_cli_job(job):
    url = job['url']
    output_template = str(DOWNLOAD_DIR / "%(id)s.%(ext)s")
    cmd = [
        "yt-dlp",
        "-f", "b[ext=mp4]/b",
        "-o", output_template,
        "--newline",
        "--progress",
        "--no-warnings",
        "-N", "4",
        "--retries", "10",
        "--fragment-retries", "10",
        "--socket-timeout", "30",
        "--print", "after_move:FILEPATH:%(filepath)s",
        url
    ]
    max_attempts = 30
    stall_sec = 180

    try:
        for attempt in range(1, max_attempts + 1):
            job['attempt'] = attempt
            process = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT,
                limit=1024 * 1024
            )
            error_lines = []
            last_progress_time = 0.0
            stalled = False

            while True:
                try:
                    line = await asyncio.wait_for(process.stdout.readline(), timeout=stall_sec)
                except asyncio.TimeoutError:
                    stalled = True
                    break
                if not line:
                    break
                line_str = line.decode('utf-8', errors='ignore').strip()
                if not line_str:
                    continue

                if line_str.startswith("FILEPATH:"):
                    job['filename'] = line_str[len("FILEPATH:"):].strip()
                elif line_str.startswith("[download]"):
                    if "Destination:" in line_str and not job['filename']:
                        job['filename'] = line_str.split("Destination:", 1)[1].strip()
                    elif "has already been downloaded" in line_str:
                        job['filename'] = line_str.split("[download]", 1)[1].replace("has already been downloaded", "").strip()
                    if '%' in line_str:
                        job['downloaded_any'] = True
                    now = time.monotonic()
                    if now - last_progress_time >= 0.5:
                        last_progress_time = now
                        job['progress'] = f"📥 {line_str}"
                elif line_str.startswith("[Merger]") or line_str.startswith("[ExtractAudio]"):
                    job['progress'] = "⚙️ 映像と音声を結合中..."
                elif line_str.startswith("ERROR"):
                    error_lines.append(line_str)
                elif line_str.startswith("[hlsnative]") or line_str.startswith("[info]"):
                    job['progress'] = f"ℹ️ {line_str}"

            if stalled:
                # 停止を検知: 穏やかに終了させ、続きから再開する
                process.terminate()
                try:
                    await asyncio.wait_for(process.wait(), timeout=10)
                except asyncio.TimeoutError:
                    process.kill()
                    await process.wait()
                error_lines.append("一定時間応答がなかったため再接続しました")
            else:
                await process.wait()
                if process.returncode == 0:
                    job['status'] = 'done'
                    job['progress'] = '完了しました！'
                    return

            job['error'] = "\n".join(error_lines) or f"終了コード {process.returncode}"

            # 1%も進まない失敗(URL不正・非対応サイトなど)は早めに打ち切る
            if not job['downloaded_any'] and attempt >= 3:
                break

            if attempt < max_attempts:
                job['progress'] = f"⚠️ 中断されたため自動で再開します ({attempt}/{max_attempts}) 続きから再開します..."
                await asyncio.sleep(min(3 * attempt, 15))

        job['status'] = 'error'
    except Exception as e:
        job['status'] = 'error'
        traceback.print_exc()
        job['error'] = f"サーバー内部エラー: {e}"


def direct_filename(url, key):
    name = unquote(pathlib.Path(urlparse(url).path).name) or "video.mp4"
    name = re.sub(r'[\\/:*?"<>|]', '_', name)
    return f"{key}_{name}"


def job_log(job, msg):
    logs = job.setdefault('log', [])
    logs.append(time.strftime('%H:%M:%S') + ' ' + msg)
    del logs[:-8]


def load_meta(meta_path):
    try:
        return json.loads(meta_path.read_text(encoding='utf-8'))
    except Exception:
        return {}


def save_meta(meta_path, meta):
    try:
        meta_path.write_text(json.dumps(meta), encoding='utf-8')
    except Exception:
        pass


def discard_partial(part_path, meta_path):
    for p in (part_path, meta_path):
        try:
            p.unlink()
        except Exception:
            pass


async def ytdlp_extract(url):
    """yt-dlpで直接メディアURLとヘッダーを取得する(ダウンロードはしない)"""
    process = await asyncio.create_subprocess_exec(
        "yt-dlp", "-f", "b[ext=mp4]/b", "-j", "--no-warnings", "--no-playlist", url,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        limit=16 * 1024 * 1024
    )
    try:
        stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=120)
    except asyncio.TimeoutError:
        process.kill()
        await process.wait()
        raise RuntimeError("yt-dlpの情報取得がタイムアウトしました")

    if process.returncode != 0:
        msg = stderr.decode('utf-8', errors='ignore').strip()
        raise RuntimeError(msg[-300:] or f"yt-dlp終了コード {process.returncode}")

    for line in stdout.decode('utf-8', errors='ignore').splitlines():
        line = line.strip()
        if line:
            return json.loads(line)
    raise RuntimeError("yt-dlpの出力が空でした")


async def resumable_download(job, source_fn, final_path, max_attempts=100):
    """
    同じURLに対してRangeで続きから再開するダウンロード。
    継ぎ目の破損を防ぐため、サイズ/ETag/再開位置を毎回検証し、不一致なら破棄して最初からやり直す。
    source_fn: async () -> (url, headers)  (URL期限切れ時に取り直す)
    """
    part_path = final_path.with_name(final_path.name + '.part')
    meta_path = final_path.with_name(final_path.name + '.meta')
    job['filename'] = final_path.name

    if final_path.exists() and final_path.stat().st_size > 0:
        job['status'] = 'done'
        job['progress'] = '完了しました！'
        return

    timeout = httpx.Timeout(connect=20.0, read=30.0, write=30.0, pool=30.0)
    source = None
    refresh = False
    fatal_count = 0

    for attempt in range(1, max_attempts + 1):
        job['attempt'] = attempt
        try:
            if source is None or refresh:
                job['progress'] = '🔗 ダウンロードURLを取得しています...'
                source = await source_fn()
                refresh = False
            dl_url, base_headers = source

            meta = load_meta(meta_path)
            start_size = part_path.stat().st_size if part_path.exists() else 0
            if start_size > 0 and not (meta.get('total') or meta.get('etag') or meta.get('last_modified')):
                # 整合性を検証できない途中ファイルは破棄 (継ぎ目の破損防止)
                job_log(job, "検証できない途中ファイルを破棄して最初から取得します")
                discard_partial(part_path, meta_path)
                meta = {}
                start_size = 0

            req_headers = dict(base_headers)
            req_headers['Accept-Encoding'] = 'identity'
            if start_size > 0:
                req_headers['Range'] = f'bytes={start_size}-'
                validator = meta.get('etag') or meta.get('last_modified')
                if validator:
                    req_headers['If-Range'] = validator

            new_meta = {}
            transport = httpx.AsyncHTTPTransport(local_address="0.0.0.0", retries=3)
            async with httpx.AsyncClient(timeout=timeout, follow_redirects=True, transport=transport) as client:
                async with client.stream('GET', dl_url, headers=req_headers) as r:
                    code = r.status_code

                    if code == 416:
                        known = meta.get('total')
                        if known and start_size == known:
                            part_path.replace(final_path)
                            discard_partial(part_path, meta_path)
                            job['status'] = 'done'
                            job['progress'] = '完了しました！'
                            return
                        discard_partial(part_path, meta_path)
                        raise IOError("再開位置が不正(416)のため最初からやり直します")

                    if code in (401, 403, 404, 410):
                        refresh = True
                        fatal_count += 1
                        if fatal_count >= 4:
                            job['status'] = 'error'
                            job['error'] = f"動画サーバーがエラーを返しました: HTTP {code}"
                            return
                        raise IOError(f"HTTP {code} (URLを取得し直します)")

                    r.raise_for_status()
                    fatal_count = 0

                    etag = r.headers.get('ETag')
                    last_modified = r.headers.get('Last-Modified')

                    if code == 206:
                        cr = re.match(r'bytes (\d+)-(\d+)/(\d+|\*)', r.headers.get('Content-Range', ''))
                        if not cr or int(cr.group(1)) != start_size:
                            discard_partial(part_path, meta_path)
                            raise IOError("サーバーの再開位置が一致しないため最初からやり直します")
                        total = int(cr.group(3)) if cr.group(3) != '*' else None
                        if meta.get('total') and total and meta['total'] != total:
                            discard_partial(part_path, meta_path)
                            raise IOError("ファイルサイズが前回と異なるため最初からやり直します")
                        if meta.get('etag') and etag and meta['etag'] != etag:
                            discard_partial(part_path, meta_path)
                            raise IOError("ファイルが前回と異なるため最初からやり直します")
                        mode = 'ab'
                        new_meta = {
                            'total': total or meta.get('total'),
                            'etag': etag or meta.get('etag'),
                            'last_modified': last_modified or meta.get('last_modified'),
                        }
                    else:
                        # 200: 最初から (Range無視 / If-Range不一致 / 初回)
                        cl = r.headers.get('Content-Length')
                        total = int(cl) if cl and cl.isdigit() else None
                        mode = 'wb'
                        start_size = 0
                        new_meta = {'total': total, 'etag': etag, 'last_modified': last_modified}

                    save_meta(meta_path, new_meta)

                    downloaded = start_size
                    last_progress_time = time.monotonic()
                    last_bytes = downloaded
                    async with aiofiles.open(part_path, mode) as f:
                        async for chunk in r.aiter_bytes(chunk_size=65536):
                            await f.write(chunk)
                            downloaded += len(chunk)
                            now = time.monotonic()
                            if now - last_progress_time >= 0.5:
                                speed = (downloaded - last_bytes) / (now - last_progress_time) / 1048576
                                last_progress_time = now
                                last_bytes = downloaded
                                mb = downloaded / 1048576
                                if total:
                                    job['progress'] = f"📥 {mb:.1f}MB / {total / 1048576:.1f}MB ({downloaded * 100 / total:.1f}%) {speed:.1f}MB/s"
                                else:
                                    job['progress'] = f"📥 {mb:.1f}MB {speed:.1f}MB/s"
                                job['downloaded_any'] = True

            size = part_path.stat().st_size
            total = new_meta.get('total')
            if total and size > total:
                discard_partial(part_path, meta_path)
                raise IOError(f"サイズ超過({size}/{total})のため最初からやり直します")
            if total and size < total:
                raise IOError(f"途中で切断されました ({size}/{total})")

            part_path.replace(final_path)
            try:
                meta_path.unlink()
            except Exception:
                pass
            job['status'] = 'done'
            job['progress'] = '完了しました！'
            return

        except Exception as e:
            reason = str(e) or e.__class__.__name__
            job['error'] = reason
            job_log(job, f"試行{attempt}: {reason[:120]}")
            job['progress'] = f"⚠️ 中断されたため自動で再開します ({attempt}/{max_attempts}) 続きから再開します..."
            await asyncio.sleep(min(2 * attempt, 10))

    job['status'] = 'error'


async def run_direct_job(job):
    """自作(直接URL)ダウンロード"""
    url = job['url']
    final_path = DOWNLOAD_DIR / direct_filename(url, job['key'])

    async def source_fn():
        return url, {**FETCH_HEADERS, "Referer": url}

    try:
        await resumable_download(job, source_fn, final_path)
    except Exception as e:
        traceback.print_exc()
        job['status'] = 'error'
        job['error'] = f"サーバー内部エラー: {e}"


async def run_ytdlp_job(job):
    """yt-dlp取得: 直接URLを取得してURL固定で再開ダウンロード。直接URLでない場合はyt-dlp(CLI)にフォールバック"""
    url = job['url']
    try:
        info = None
        for i in range(1, 4):
            try:
                job['progress'] = f"🔍 yt-dlpで動画情報を取得中... ({i}/3)"
                info = await ytdlp_extract(url)
                break
            except Exception as e:
                reason = str(e) or e.__class__.__name__
                job['error'] = reason
                job_log(job, f"情報取得{i}: {reason[:120]}")
                await asyncio.sleep(3)

        if info is None:
            job['status'] = 'error'
            job['error'] = f"yt-dlpで動画情報を取得できませんでした: {job['error']}"
            return

        direct_url = info.get('url')
        protocol = str(info.get('protocol') or '')
        if not direct_url or protocol not in ('http', 'https'):
            job_log(job, f"直接URLではない({protocol or '不明'})ためyt-dlpで取得します")
            await run_ytdlp_cli_job(job)
            return

        vid = re.sub(r'[^\w.-]', '_', str(info.get('id') or job['key']))
        ext = re.sub(r'[^\w]', '', str(info.get('ext') or 'mp4')) or 'mp4'
        final_path = DOWNLOAD_DIR / f"v5_{vid}.{ext}"
        cache = {'info': info}

        async def source_fn():
            i = cache.pop('info', None) or await ytdlp_extract(url)
            headers = dict(i.get('http_headers') or {})
            headers.setdefault('User-Agent', FETCH_HEADERS['User-Agent'])
            if i.get('cookies'):
                headers['Cookie'] = i['cookies']
            return i['url'], headers

        await resumable_download(job, source_fn, final_path)
    except Exception as e:
        traceback.print_exc()
        job['status'] = 'error'
        job['error'] = f"サーバー内部エラー: {e}"


def start_job(key, url, runner, kind='download'):
    job = JOBS.get(key)
    if job:
        if job['status'] == 'running':
            return key
        if job['status'] == 'done' and job['filename'] and resolve_download_file(job['filename']):
            return key

    job = {
        'key': key,
        'kind': kind,
        'result': None,
        'log': [],
        'url': url,
        'status': 'running',
        'progress': '🚀 ダウンロードを開始します...',
        'filename': None,
        'error': '',
        'attempt': 0,
        'downloaded_any': False,
    }
    JOBS[key] = job
    job['task'] = asyncio.create_task(runner(job))
    return key


@app.route('/yt-dlp/start')
async def yt_dlp_start():
    url = request.args.get('url', '').strip()
    if not url or not re.match(r'^https?://', url):
        return {'ok': False, 'message': '不正なURLです'}, 400
    key = start_job(job_key(url), url, run_ytdlp_job)
    return {'ok': True, 'job': key}


@app.route('/direct/start')
async def direct_start():
    url = request.args.get('video_url', '').strip()
    if not url or not re.match(r'^https?://', url):
        return {'ok': False, 'message': '不正なURLです'}, 400

    # m3u8 はプレイリストなので yt-dlp に任せる
    if urlparse(url).path.lower().endswith('.m3u8'):
        key = start_job(job_key(url), url, run_ytdlp_job)
    else:
        key = start_job(job_key('direct:' + url), url, run_direct_job)
    return {'ok': True, 'job': key}


@app.route('/yt-dlp/status')
async def yt_dlp_status():
    key = request.args.get('job', '').strip()
    job = JOBS.get(key)
    if not job:
        return {'ok': False, 'message': 'ジョブが見つかりません(サーバーが再起動した可能性があります)'}, 404

    result = {'ok': True, 'status': job['status'], 'progress': job['progress'], 'log': job.get('log', [])[-6:]}
    if job['status'] == 'done' and job.get('kind') == 'analyze':
        result['result'] = job['result']
    elif job['status'] == 'done':
        fn_param = pathlib.Path(job['filename']).name if job['filename'] else ""
        result['file_url'] = f"/yt-dlp/file?path={quote(fn_param)}"
        result['stream_url'] = f"/stream/file?path={quote(fn_param)}"
    elif job['status'] == 'error':
        result['error'] = job['error'][:300]
    return result


# --- ファイルストリーミング・プロキシ & ダウンロード ---

def resolve_download_file(filename):
    """[v1] ダウンロードディレクトリ外へのアクセスを防ぐ"""
    safe_name = pathlib.Path(filename).name
    if not safe_name:
        return None
    file_path = DOWNLOAD_DIR / safe_name
    if not file_path.exists() or not file_path.is_file():
        return None
    return file_path


async def file_stream_response(file_path, extra_headers=None):
    """[v1] Range 対応のファイル配信 (長い動画のシーク対応)"""
    size = file_path.stat().st_size
    start, end = 0, size - 1
    status = 200

    range_header = request.headers.get('Range', '')
    m = re.match(r'bytes=(\d*)-(\d*)', range_header)
    if m and (m.group(1) or m.group(2)):
        if m.group(1):
            start = int(m.group(1))
            if m.group(2):
                end = min(int(m.group(2)), size - 1)
        else:
            # 末尾からのバイト数指定 (bytes=-N)
            start = max(size - int(m.group(2)), 0)
        if start > end or start >= size:
            return Response("Range Not Satisfiable", status=416,
                            headers={"Content-Range": f"bytes */{size}"})
        status = 206

    length = end - start + 1

    async def stream_file():
        async with aiofiles.open(file_path, mode='rb') as f:
            await f.seek(start)
            remaining = length
            while remaining > 0:
                chunk = await f.read(min(65536, remaining))
                if not chunk:
                    break
                remaining -= len(chunk)
                yield chunk

    headers = {
        "Content-Type": "video/mp4",
        "Content-Length": str(length),
        "Accept-Ranges": "bytes",
    }
    if status == 206:
        headers["Content-Range"] = f"bytes {start}-{end}/{size}"
    if extra_headers:
        headers.update(extra_headers)

    resp = Response(stream_file(), status=status, headers=headers)
    resp.timeout = None  # [v1]
    return resp


@app.route('/stream/file')
async def stream_file_route():
    file_path = resolve_download_file(request.args.get('path', '').strip())
    if not file_path:
        return "ファイルが見つかりません", 404
    return await file_stream_response(file_path)


@app.route('/yt-dlp/file')
async def yt_dlp_file_route():
    file_path = resolve_download_file(request.args.get('path', '').strip())
    if not file_path:
        return "ファイルが見つかりません", 404
    return await file_stream_response(
        file_path,
        {"Content-Disposition": f"attachment; filename*=UTF-8''{quote(file_path.name)}"}
    )


@app.route('/download')
async def download():
    video_url = request.args.get('video_url')
    if not video_url:
        return "URLが指定されていません", 400

    filename = pathlib.Path(urlparse(video_url).path).name or "video.mp4"

    headers = {
        **FETCH_HEADERS,
        "Referer": video_url,
    }

    timeout = httpx.Timeout(connect=15.0, read=None, write=None, pool=None)
    transport = httpx.AsyncHTTPTransport(local_address="0.0.0.0", retries=3)

    client = None
    r = None
    try:
        client = httpx.AsyncClient(timeout=timeout, follow_redirects=True, transport=transport)
        req = client.build_request("GET", video_url, headers=headers)
        r = await client.send(req, stream=True)
        r.raise_for_status()
    except httpx.ConnectError as e:
        if r: await r.aclose()
        if client: await client.aclose()
        return f"接続失敗: {video_url} へ到達できませんでした。(詳細: {e})", 502
    except httpx.HTTPStatusError as e:
        if r: await r.aclose()
        if client: await client.aclose()
        return f"動画サーバーがエラーを返しました: {e.response.status_code}", 502
    except Exception as e:
        if r: await r.aclose()
        if client: await client.aclose()
        return f"ダウンロードエラー: {e}", 500

    @stream_with_context
    async def stream_download():
        try:
            async for chunk in r.aiter_bytes(chunk_size=65536):
                yield chunk
        finally:
            await r.aclose()
            await client.aclose()

    response_headers = {
        "Content-Disposition": f"attachment; filename*=UTF-8''{quote(filename)}",
        "Content-Type": r.headers.get("Content-Type", "video/mp4")
    }
    if "Content-Length" in r.headers:
        response_headers["Content-Length"] = r.headers["Content-Length"]

    resp = Response(stream_download(), headers=response_headers)
    resp.timeout = None  # [v1] 長時間ダウンロードが60秒で切れないようにする
    return resp


if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000)
