# `p-limit` のコードを読んで、Promise の並行数制御を TypeScript で理解する

非同期処理を `Promise.all()` に渡すと、開始できる処理は一度に始まる。HTTP API、ファイル操作、DB 接続などに対してそれをそのまま行うと、相手側の上限や自分のリソースを簡単に超えてしまう。

この記事では Promise の並行数を制御する OSS、[`p-limit`](https://github.com/sindresorhus/p-limit) の実装を読む。対象は `7.3.1`（コミット [`df47604`](https://github.com/sindresorhus/p-limit/tree/df476048d023ff868cd45b35ee47f5fb0ca2b25a)）である。実装本体は JavaScript だが、公開 API の型定義を持つため、利用例は TypeScript で示す。

## 結論

`p-limit` は「実行中の数」と「未実行の FIFO キュー」を分け、タスクを終えた瞬間に次の 1 件だけを開始することで並行数を守っている。

重要なのは、利用者へ返す Promise をタスクの完了まで待たずに解決している点だ。これにより `limit(() => task())` が、タスク自身の成功値・失敗をそのまま表す Promise になる。一方、内部では成功・失敗のどちらでも完了を待ち、必ず実行中の数を減らす。失敗したタスクがあってもキューが停止しない。

## まず使い方を確認する

例えば URL の一覧を最大 3 件ずつ取得したい場合は次のように書ける。

```ts
import pLimit from 'p-limit';

const limit = pLimit({concurrency: 3});

const urls = [
  'https://example.com/a',
  'https://example.com/b',
  'https://example.com/c',
  'https://example.com/d',
];

const responses = await Promise.all(
  urls.map(url => limit(() => fetch(url))),
);
```

ここで `urls.map()` 自体は全件を直ちに行う。しかし `fetch` を呼ぶ関数は `limit` に登録され、同時に実行されるのは 3 件までになる。`Promise.all()` の結果の順序は入力順であり、完了順ではない。

`p-limit` が返す値は単なる関数ではない。型定義では呼び出しシグネチャに加えて、次の観測・操作 API を持つ `LimitFunction` として表現されている。

```ts
type LimitFunction = {
  readonly activeCount: number;
  readonly pendingCount: number;
  concurrency: number;
  clearQueue(): void;
  map<Input, Output>(
    input: Iterable<Input>,
    mapper: (value: Input, index: number) => Output | PromiseLike<Output>,
  ): Promise<Output[]>;
};
```

実際の定義には、関数を呼び出すためのジェネリックな呼び出しシグネチャもある。`Arguments extends unknown[]` を使うことで、元の関数の引数と戻り値を失わずに `Promise<ReturnType>` として返している。これは「並行数制御」という横断的な機能を加えても、呼び出す関数の型を壊さない設計である。

## 実装を三つの状態に分解する

[`index.js`](https://github.com/sindresorhus/p-limit/blob/df476048d023ff868cd45b35ee47f5fb0ca2b25a/index.js) の中心となる状態は非常に小さい。

| 状態 | 意味 | 変わるタイミング |
| --- | --- | --- |
| `concurrency` | 同時に走らせてよい上限 | 初期化時、または setter |
| `activeCount` | すでに開始し、まだ終わっていない数 | 開始時に +1、完了時に -1 |
| `queue` | まだ関数本体を呼んでいないタスク | 登録時に追加、開始時に取り出す |

開始可否は `activeCount < concurrency && queue.size > 0` だけで決まる。条件を満たしたときに `activeCount` を先に増やし、それからキュー先頭を実行する。この順番によって、同じイベントループの中で何度 `resumeNext()` を呼んでも上限を通り抜けない。

流れを擬似コードにすると次の通りである。

```ts
function resumeNext() {
  if (activeCount < concurrency && queue.size > 0) {
    activeCount += 1;
    queue.dequeue().run();
  }
}

async function run(task: () => unknown, resolve: (value: unknown) => void) {
  const result = Promise.resolve().then(task);
  resolve(result);

  try {
    await result;
  } catch {
    // 利用者へ返した Promise の失敗は保持する
  }

  activeCount -= 1;
  resumeNext();
}
```

実コードでは `Promise.resolve().then(task)` 相当を async IIFE で書いている。同期的に例外を投げる関数も Promise の rejection として扱えるようにするためだ。

## なぜ利用者の Promise を先に `resolve` するのか

一見すると、`await result` の後で `resolve(result)` すればよさそうに見える。しかしその場合、内部の後始末と利用者が受け取る結果が不必要に結び付く。

`p-limit` は `result` を作った直後に外側の Promise を `resolve(result)` する。Promise を別の Promise で解決すると、その状態は内側に追従する。従って利用者には、元タスクと同じ成功値または同じ rejection reason が返る。

内部側では別途 `await result` し、catch で握りつぶしたうえで `next()` を実行する。ここでの catch はエラーを隠すためではない。外側へ既に渡した Promise の rejection はそのままで、内部の async 関数が未処理 rejection にならず、かつ後続のタスクを必ず開始するためのものだ。

この性質は [`does not ignore errors`](https://github.com/sindresorhus/p-limit/blob/df476048d023ff868cd45b35ee47f5fb0ca2b25a/test.js#L118-L135) と [`continues after sync throw`](https://github.com/sindresorhus/p-limit/blob/df476048d023ff868cd45b35ee47f5fb0ca2b25a/test.js#L57-L72) で確認されている。失敗は呼び出し元へ伝播し、同期例外の後でもキュー内の次の処理は実行される。

## キューに関数を直接入れない理由

`enqueue()` は `run` 関数をそのままキューに入れていない。まず内部 Promise の `resolve` をキューに保持し、取り出した後に `.then(run.bind(...))` で `run` を呼ぶ。

これは単なる遅延実行ではなく、非同期実行コンテキストを保つ意図がある。Node.js の `AsyncLocalStorage` は、ログの相関 ID やリクエストスコープのような情報を非同期処理に引き継ぐ仕組みだ。`p-limit` のテストは 100 個の異なるコンテキストでタスクを登録し、タスク内で登録元の ID を読めることを検証している（[`propagates async execution context properly`](https://github.com/sindresorhus/p-limit/blob/df476048d023ff868cd45b35ee47f5fb0ca2b25a/test.js#L42-L57)）。

キューライブラリを使う場合、「あとで関数を呼べば同じ」と考えがちである。だが Node.js ではいつ、どの Promise 連鎖で実行を再開するかが可観測な設計になる。このテストがあることで、実装上の一見遠回りな Promise が削除されにくくなっている。

## `clearQueue()` はキャンセルではない

`clearQueue()` が対象にするのは未開始のタスクだけである。既に開始済みの処理を止めることはできない。JavaScript の Promise 自体に汎用的なキャンセル機構がないため、これは自然な境界である。

デフォルトの `clearQueue()` はキューから消すだけなので、消されたタスクの Promise は解決も reject もされない。終了処理で `Promise.all()` を待っているアプリケーションでは、これが待ち続ける原因になる。

その場合は `rejectOnClear: true` を選ぶ。

```ts
const limit = pLimit({concurrency: 2, rejectOnClear: true});

const pending = limit(() => fetch('https://example.com/slow'));
limit.clearQueue();

await pending; // 未開始だった場合は AbortError で reject される
```

実装はキュー内の各要素に `reject` を持たせ、`AbortSignal.abort().reason` で reject している。型定義と README も、`Promise.all()` を await するなら `rejectOnClear` を推奨している。[`clearQueue` のテスト](https://github.com/sindresorhus/p-limit/blob/df476048d023ff868cd45b35ee47f5fb0ca2b25a/test.js#L184-L223) は、通常モードのキュー消去と、オプション指定時の `AbortError` の両方を検証している。

なお、実行中の HTTP リクエストまで止めたいなら、`fetch` などタスク自身が受け取る `AbortSignal` を別途 abort する必要がある。`p-limit` のキュー削除と I/O の中断は別の責務だ。

## 並行数を変更するときの microtask

`limit.concurrency = 4` の setter は、上限を更新した直後に `queueMicrotask()` を予約し、その中で空き枠が尽きるまで `resumeNext()` を呼ぶ。増加させた上限をすぐに埋めるためである。

ここで同期ループにせず microtask にしているのは、setter の呼び出し中に実行コンテキストを切り替えないためと読める。実際に、並行数を 2 から 4 に増やしたとき、実行数が 4 まで増えることはテストされている（[`change concurrency to bigger value`](https://github.com/sindresorhus/p-limit/blob/df476048d023ff868cd45b35ee47f5fb0ca2b25a/test.js#L344-L361)）。

一方、上限を 4 から 2 に下げても、すでに実行中の 4 件は止めない。以後の補充を 2 未満になるまで待つだけである。これは処理を強制中断せず、設定変更後の不変条件を守る実装だ。

## アプリケーションでの実践例

API の一時的な失敗をリトライする場合も、リトライを limiter の外側に置くと、待機中のリトライが同時に大量発生する。1 回のリクエスト試行を limiter に通す方が、相手サービスに対する同時接続数を正確に制限できる。

```ts
import pLimit from 'p-limit';

const limit = pLimit({concurrency: 4});

async function fetchJson(url: string): Promise<unknown> {
  const response = await fetch(url);
  if (!response.ok) {
    throw new Error(`HTTP ${response.status}: ${url}`);
  }

  return response.json();
}

async function fetchWithRetry(url: string): Promise<unknown> {
  for (let attempt = 1; attempt <= 3; attempt += 1) {
    try {
      return await limit(() => fetchJson(url));
    } catch (error) {
      if (attempt === 3) throw error;
      await new Promise(resolve => setTimeout(resolve, attempt * 200));
    }
  }

  throw new Error('unreachable');
}
```

ただし、この構成で制御するのは「試行中のリクエスト数」であり、毎秒何件までというレート制限ではない。429 を避ける目的なら、API が返す `Retry-After`、指数バックオフ、必要なら時間窓ベースのレートリミッターを組み合わせる。

また、同じ `limit` の内側から同じ `limit` を await してはいけない。外側のタスクが枠を占有したまま内側のタスクの実行を待つため、上限まで外側のタスクで埋まるとデッドロックする。これは [`index.d.ts`](https://github.com/sindresorhus/p-limit/blob/df476048d023ff868cd45b35ee47f5fb0ca2b25a/index.d.ts) にも明記されている。内側には別の limiter を使うか、処理を一つのタスクにまとめる。

## 読んで分かった設計上のポイント

`p-limit` は小さなライブラリだが、実用的な非同期ライブラリが守るべき境界が凝縮されている。

- 実行中と待機中を別の状態として持ち、開始前にカウントを更新する。
- タスクの結果・失敗は利用者へそのまま返し、内部では完了処理を必ず行う。
- キューの破棄と、すでに開始した I/O のキャンセルを混同しない。
- 非同期コンテキストの継承をテストで仕様化する。
- 実装の説明だけでなく、上限・例外・順序・設定変更をテストで固定する。

並行数制御を自作する際は、まずこの二つをテストに落とすとよい。「任意の時点で `activeCount <= concurrency`」と「成功・失敗のいずれでも空き枠が 1 つ返却される」である。`p-limit` はこの基本を、型と小さな API、そして具体的な回帰テストで崩れにくくしている。

## 参照したコード

- [`p-limit` 7.3.1 のリポジトリ`](https://github.com/sindresorhus/p-limit/tree/df476048d023ff868cd45b35ee47f5fb0ca2b25a)
- [`index.js` — キュー、実行、完了処理](https://github.com/sindresorhus/p-limit/blob/df476048d023ff868cd45b35ee47f5fb0ca2b25a/index.js)
- [`index.d.ts` — 公開 API と型](https://github.com/sindresorhus/p-limit/blob/df476048d023ff868cd45b35ee47f5fb0ca2b25a/index.d.ts)
- [`test.js` — 並行数・エラー・コンテキストのテスト](https://github.com/sindresorhus/p-limit/blob/df476048d023ff868cd45b35ee47f5fb0ca2b25a/test.js)
