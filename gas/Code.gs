// ==========================================
// 設定項目
// ==========================================
const SHEET_NAME = 'tasks'; // シート名
// 簡易認証用トークン（★貼り付け後、自分で決めた長いランダムな文字列に書き換えてください）
const API_TOKEN = '***';
const MAX_RETRY = 3; // 自動リトライ上限回数

// カラム定義（1行目のヘッダー名と完全一致させること）
const COLS = {
  TASK_ID: 'task_id',
  STATUS: 'status',
  TITLE: 'title',
  PURPOSE: 'purpose',
  GOAL: 'goal', // final_goal から変更
  APPROACH: 'approach',
  REFERENCES: 'references',
  DUE_DATE: 'due_date',
  PRIORITY: 'priority',
  TARGET_REPO_PATH: 'target_repo_path',
  RESULT_SUMMARY: 'result_summary',
  ERROR_LOG: 'error_log',
  RETRY_COUNT: 'retry_count',
  CREATED_AT: 'created_at',
  STARTED_AT: 'started_at',
  COMPLETED_AT: 'completed_at'
};

/**
 * POSTリクエストのエントリーポイント
 * ブリッジ（PC側のプログラム）から JSON でアクションを受け取る
 */
function doPost(e) {
  const lock = LockService.getScriptLock();
  // 同時実行による二重取得を防ぐため最大10秒ロック待機
  if (!lock.tryLock(10000)) {
    return createJsonResponse({ success: false, error: 'Server is busy (Lock timeout)' });
  }

  try {
    const params = JSON.parse(e.postData.contents);

    // API_TOKEN が初期値のままなら、すべての依頼を断る
    if (API_TOKEN === '***') {
      return createJsonResponse({ success: false, error: 'API_TOKEN is not set: change it in Code.gs and redeploy' });
    }

    // トークン認証
    if (params.token !== API_TOKEN) {
      return createJsonResponse({ success: false, error: 'Unauthorized: Invalid token' });
    }

    const action = params.action;
    let result;

    switch (action) {
      case 'fetch_next':
        result = handleFetchNext();
        break;
      case 'complete':
        result = handleComplete(params.task_id, params.result_summary, params.next_status, params.target_repo_path);
        break;
      case 'fail':
        result = handleFail(params.task_id, params.error_log, params.target_repo_path);
        break;
      default:
        result = { success: false, error: `Unknown action: ${action}` };
    }

    return createJsonResponse(result);

  } catch (err) {
    return createJsonResponse({ success: false, error: err.toString() });
  } finally {
    lock.releaseLock();
  }
}

/**
 * 1. 未着手(pending)タスクを期限が近い順に1件取得し、「in_progress」に更新する
 */
function handleFetchNext() {
  const sheet = SpreadsheetApp.getActiveSpreadsheet().getSheetByName(SHEET_NAME);
  if (!sheet) throw new Error(`Sheet "${SHEET_NAME}" not found.`);

  const data = sheet.getDataRange().getValues();
  if (data.length <= 1) {
    return { success: true, task: null, message: 'タスクが存在しません' };
  }

  const headers = data[0];
  const colIdx = getColIndexMap(headers);

  // 未着手(pending)タスクを抽出
  const candidates = [];
  for (let i = 1; i < data.length; i++) {
    const row = data[i];
    if (row[colIdx[COLS.STATUS]] === 'pending') {
      candidates.push({
        rowIndex: i + 1, // スプレッドシートの行番号（1始まり）
        data: row
      });
    }
  }

  if (candidates.length === 0) {
    return { success: true, task: null, message: '未着手のタスクはありません' };
  }

  // ソート：1. due_date昇順 -> 2. priority(high>medium>low) -> 3. created_at昇順
  const priorityWeight = { 'high': 1, 'medium': 2, 'low': 3 };

  candidates.sort((a, b) => {
    const dueA = parseDateSafe(a.data[colIdx[COLS.DUE_DATE]]);
    const dueB = parseDateSafe(b.data[colIdx[COLS.DUE_DATE]]);
    if (dueA !== dueB) return dueA - dueB;

    const prioA = priorityWeight[a.data[colIdx[COLS.PRIORITY]]] || 99;
    const prioB = priorityWeight[b.data[colIdx[COLS.PRIORITY]]] || 99;
    if (prioA !== prioB) return prioA - prioB;

    const createdA = parseDateSafe(a.data[colIdx[COLS.CREATED_AT]]);
    const createdB = parseDateSafe(b.data[colIdx[COLS.CREATED_AT]]);
    return createdA - createdB;
  });

  // 先頭の1件を選択
  const target = candidates[0];
  const nowStr = formatDateNow();

  // ステータスを「in_progress」、処理開始日時を記録
  sheet.getRange(target.rowIndex, colIdx[COLS.STATUS] + 1).setValue('in_progress');
  if (colIdx[COLS.STARTED_AT] !== undefined) {
    sheet.getRange(target.rowIndex, colIdx[COLS.STARTED_AT] + 1).setValue(nowStr);
  }

  // タスクオブジェクトを組み立てて返却
  const taskObj = {};
  headers.forEach((h, idx) => {
    let val = target.data[idx];
    if (val instanceof Date) {
      val = Utilities.formatDate(val, 'Asia/Tokyo', 'yyyy-MM-dd HH:mm:ss');
    }
    taskObj[h] = val;
  });
  taskObj[COLS.STATUS] = 'in_progress';
  taskObj[COLS.STARTED_AT] = nowStr;

  return { success: true, task: taskObj };
}

/**
 * 2. タスク完了報告（デフォルトは「in_review」にする）
 */
function handleComplete(taskId, resultSummary, nextStatus = 'in_review', targetPath) {
  if (!taskId) return { success: false, error: 'task_id is required' };

  const sheet = SpreadsheetApp.getActiveSpreadsheet().getSheetByName(SHEET_NAME);
  const data = sheet.getDataRange().getValues();
  const headers = data[0];
  const colIdx = getColIndexMap(headers);

  const rowIndex = findRowByTaskId(data, colIdx[COLS.TASK_ID], taskId);
  if (rowIndex === -1) return { success: false, error: `Task not found: ${taskId}` };

  const nowStr = formatDateNow();
  const statusToSet = nextStatus || 'in_review';
  sheet.getRange(rowIndex, colIdx[COLS.STATUS] + 1).setValue(statusToSet);

  if (colIdx[COLS.RESULT_SUMMARY] !== undefined) {
    sheet.getRange(rowIndex, colIdx[COLS.RESULT_SUMMARY] + 1).setValue(resultSummary || '');
  }
  if (colIdx[COLS.COMPLETED_AT] !== undefined) {
    sheet.getRange(rowIndex, colIdx[COLS.COMPLETED_AT] + 1).setValue(nowStr);
  }
  const pathSaved = saveTargetPath(sheet, data, rowIndex, colIdx, targetPath);

  return { success: true, task_id: taskId, status: statusToSet, path_saved: pathSaved };
}

/**
 * 3. タスク失敗報告（リトライ上限までは「pending」に戻す）
 */
function handleFail(taskId, errorLog, targetPath) {
  if (!taskId) return { success: false, error: 'task_id is required' };

  const sheet = SpreadsheetApp.getActiveSpreadsheet().getSheetByName(SHEET_NAME);
  const data = sheet.getDataRange().getValues();
  const headers = data[0];
  const colIdx = getColIndexMap(headers);

  const rowIndex = findRowByTaskId(data, colIdx[COLS.TASK_ID], taskId);
  if (rowIndex === -1) return { success: false, error: `Task not found: ${taskId}` };

  const currentRetry = Number(data[rowIndex - 1][colIdx[COLS.RETRY_COUNT]]) || 0;
  const nextRetry = currentRetry + 1;
  const nextStatus = nextRetry >= MAX_RETRY ? 'error' : 'pending';

  sheet.getRange(rowIndex, colIdx[COLS.STATUS] + 1).setValue(nextStatus);
  if (colIdx[COLS.RETRY_COUNT] !== undefined) {
    sheet.getRange(rowIndex, colIdx[COLS.RETRY_COUNT] + 1).setValue(nextRetry);
  }
  if (colIdx[COLS.ERROR_LOG] !== undefined) {
    sheet.getRange(rowIndex, colIdx[COLS.ERROR_LOG] + 1).setValue(errorLog || 'Unknown error');
  }
  const pathSaved = saveTargetPath(sheet, data, rowIndex, colIdx, targetPath);

  return {
    success: true,
    task_id: taskId,
    status: nextStatus,
    retry_count: nextRetry,
    path_saved: pathSaved
  };
}

// ==========================================
// ヘルパー関数
// ==========================================

// ブリッジが自動作成した保存先を target_repo_path 列に書き込む。
// 人が指定した値は上書きしない。書き込まなかった場合は false を返す。
function saveTargetPath(sheet, data, rowIndex, colIdx, targetPath) {
  const col = colIdx[COLS.TARGET_REPO_PATH];
  if (!targetPath || col === undefined) return false;
  if (String(data[rowIndex - 1][col]).trim() !== '') return false;
  sheet.getRange(rowIndex, col + 1).setValue(targetPath);
  return true;
}

function getColIndexMap(headers) {
  const map = {};
  headers.forEach((h, i) => {
    map[String(h).trim()] = i;
  });
  return map;
}

function findRowByTaskId(data, idColIdx, taskId) {
  for (let i = 1; i < data.length; i++) {
    if (String(data[i][idColIdx]) === String(taskId)) {
      return i + 1;
    }
  }
  return -1;
}

function parseDateSafe(val) {
  if (!val) return Number.MAX_SAFE_INTEGER;
  if (val instanceof Date) return val.getTime();
  const parsed = Date.parse(val);
  return isNaN(parsed) ? Number.MAX_SAFE_INTEGER : parsed;
}

function formatDateNow() {
  return Utilities.formatDate(new Date(), 'Asia/Tokyo', 'yyyy-MM-dd HH:mm:ss');
}

function createJsonResponse(obj) {
  return ContentService
    .createTextOutput(JSON.stringify(obj))
    .setMimeType(ContentService.MimeType.JSON);
}
