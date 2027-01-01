# Agent Task Queue

AppSheet（Google スプレッドシート）に登録したタスクを、自宅 PC の
[OpenCode](https://opencode.ai/) エージェントに 1 件ずつ実行させる常駐プログラムです。
ローカル LLM のように同時に 1 件しか推論できない環境を想定しています。

```
AppSheet ─ スプレッドシート + GAS  <── 取得・報告 ──  このプログラム (WSL)  ──>  OpenCode ──> LLM
```

PC 側から GAS に取りに行くため、AppSheet 連携のために PC を外部公開する必要はありません。

## 必要なもの

- Windows + WSL（Linux でも `run.sh` で起動できます）
- Python 3.10 以上（標準ライブラリのみ。`pip install` は不要）
- OpenCode と、OpenCode から使える LLM
- Google アカウント（スプレッドシート、Apps Script、AppSheet）

**このフォルダは、エージェントが作業するワークスペースの直下に置いてください。**
エージェントは、このフォルダの `data/summaries/` に結果を書き込みます。

## セットアップ

### 1. スプレッドシートと GAS

1. スプレッドシートに `tasks` シートを作り、1 行目に次の見出しを入れます（下のテンプレートを使う場合は入力不要です）。

   | 見出し | 内容 |
   |---|---|
   | `task_id` | タスクの ID（重複なし） |
   | `status` | `pending` / `in_progress` / `in_review` / `error` |
   | `title` `purpose` `goal` `approach` `references` | 指示の内容 |
   | `due_date` `priority` | 取得順（期限が近い順、次に `high` > `medium` > `low`） |
   | `target_repo_path` | 作業フォルダ（空欄なら自動作成） |
   | `result_summary` `error_log` `retry_count` | 結果の書き戻し |
   | `created_at` `started_at` `completed_at` | 日時 |

   任意の列: `serial_no`（作業フォルダ名の番号）、`review_comment`（差し戻し理由）

2. Apps Script に `gas/Code.gs` を貼り付け、`API_TOKEN` を自分で決めた長いランダムな文字列に変えます。
3. ウェブアプリとしてデプロイし、URL を控えます。
4. スプレッドシートを元に AppSheet でアプリを作ります。

#### テンプレートを使う場合

テンプレート [templates/tasks_template.xlsx](templates/tasks_template.xlsx) を使うと、見出しを手で入力せずに済みます。
`tasks` と `presets`（定例タスク用、例を 1 行収録）の 2 シート入りです。

1. Google ドライブにアップロードし、Google スプレッドシートとして保存します。
2. AppSheet でアプリを作り、`presets`、`tasks` の順にテーブルを追加します。
3. 列の型や初期値は、見出しセルのメモ（`AppSheet:` で始まる文字列）で指定しています。
   メモによる指定は AppSheet の公式資料で確認できていないため、追加後に列の設定を確認してください。
4. 設定後に手で直した場合は、見出しのメモを削除してください。Regenerate でメモの内容に戻ることがあります。

### 2. `.env`

`env.example` を `.env` にコピーして値を入れます。`.env` はコミットしないでください。

| 変数 | 内容 |
|---|---|
| `GAS_WEBAPP_URL` | GAS ウェブアプリの URL |
| `GAS_API_TOKEN` | `Code.gs` の `API_TOKEN` と同じ値 |
| `OPENCODE_SERVER_USERNAME` / `PASSWORD` | OpenCode サーバーの認証情報（`external` では必須） |
| `TASK_API_TOKEN` | 任意。投入 API のトークン（空なら `data/api_token` に自動生成） |
| `DISCORD_WEBHOOK_URL` | 任意。通知先 |

### 3. `settings.json`

自分の環境に合わせて、少なくとも次を確認してください。

PC ごとに違う値（パスなど）は、同じフォルダの `settings.local.json` に書いてください。
`settings.json` より優先され、Git には含まれません。変えたい項目だけを書きます。

```json
{
  "task": {
    "path_map": { "/workspace": "/mnt/c/Users/<ユーザー名>/<ワークスペース>" }
  }
}
```

| 項目 | 内容 |
|---|---|
| `server.mode` | `external`: 起動済みの OpenCode サーバー（Docker など）に接続 / `managed`: `opencode serve` を起動 |
| `server.base_url` | `external` の接続先 |
| `task.model` / `task.agent` | OpenCode で使うモデルとエージェント |
| `task.directory`、`agent.workspace_dir` | エージェントから見たワークスペースのパス |
| `task.path_map` | エージェント側のパス → このプログラム側のパス。**`settings.local.json` に自分の環境のパスを書いてください** |
| `task.step_timeout_seconds` | 1 タスクの上限時間（秒） |
| `scheduler.max_waiting` | 承認待ちがこの件数になるまで次を先取り（`0` で先取りなし） |
| `bridge.enabled` | `false` で AppSheet の取り込みを停止 |
| `bridge.max_reruns` | 差し戻しで再実行する回数の上限 |

## 使い方

Windows では `run.bat`、Linux / WSL では `./run.sh` を使います。

```powershell
.\run.bat daemon start
```

`start.bat` をダブルクリックしても起動できます。PC を再起動した後は、もう一度起動してください。

| コマンド | 内容 |
|---|---|
| `run.bat daemon start` / `stop` / `status` | 常駐プログラムの起動・停止・状態 |
| `run.bat status` / `ls` | キューの状態・タスク一覧 |
| `run.bat approve <id>` / `reject <id>` | 承認待ちへの返答 |
| `run.bat add "..."` | 手動でタスクを追加 |
| `run.bat logs <id>` | タスクの会話ログ |
| `run.bat retry <id>` / `cancel <id>` | 再実行・取り消し |

ログは `data/queue.log`（キュー）と `data/bridge.log`（AppSheet との通信）です。

## 動き

- AppSheet の `pending` を 1 件取得して `in_progress` にします。
- `<task_root>/<serial_no>_<title>/` を作り、エージェントに作業させます（`serial_no` がなければ `task_id`）。
- エージェントがまとめのファイルを書くと、`in_review` にして結果を書き戻します。
  **内容の正しさは確認しないので、成果物は人が確認してください。**
- `status` を `pending` に戻して `review_comment` を書くと、同じフォルダでやり直します。
- 失敗は `pending` に戻して再試行し、上限（`Code.gs` の `MAX_RETRY`）で `error` になります。

## プリセットタスク（任意）

よく使うタスクは、AppSheet 側の設定だけで自動入力できます。

1. `presets` シートを作ります: `preset_id` / `preset_name` / `title` / `purpose` / `goal` / `approach` / `references` / `priority` / `target_repo_path`
2. `tasks` シートに `preset_id` 列を追加し、AppSheet で `presets` を参照する Ref 型にします。
3. 各列の Initial value に `[preset_id].[title]` のように設定します。

`preset_id` は AppSheet 専用の列で、エージェントへの指示文には含めません。

## 承認待ち

OpenCode の権限設定で確認が必要な操作（`ask`。作業フォルダ外へのアクセスなど）があると、タスクは承認待ちになります。

- 承認は PC の `run.bat approve <id>`（または投入 API）で行います。AppSheet からは承認できず、`in_progress` のまま表示されます。
- 承認待ちの間は、AppSheet の次の `pending` を取得して進めます。
- 承認待ちの時間は、タスクの上限時間に含めません。

## 安全上の注意

エージェントは、OpenCode の権限設定の範囲でファイルの変更やコマンドの実行ができます。
権限を広く `allow` にする場合は、Docker などで作業範囲を限定してください。
投入 API は `127.0.0.1` のまま使い、外部に公開する場合は認証と暗号化のある経路を使ってください。

## テスト

```sh
for t in tests/test_*.py; do python3 $t; done
```

`tests/live_e2e.py` は、実際の OpenCode と LLM を使う確認用です。

## ライセンス

[MIT License](LICENSE)
