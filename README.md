# taskqueue

Go 向けのインメモリ優先度付きタスクキューです。外部ランタイム依存ゼロで、同時実行数制御・重複制御・キャンセル分離・タイムアウト・panic 回復・状態購読を提供します。

## インストール

```sh
go get github.com/tai-kun/taskqueue
```

## 主な機能

- **ゼロ値対応**: `var q taskqueue.Queue` でそのまま利用可能（既定で無制限同時実行・自動開始）。
- **優先度付き FIFO スケジューリング**: バイナリヒープにより `Priority` 降順、同優先度は投入順（FIFO）で実行。
- **動的な同時実行数制御**: `WithConcurrency(n)` / `SetConcurrency(n)`。増加時は即座に起動し、減少時は実行中タスクを中断せず新規開始のみ抑制。
- **衝突ポリシー**: 同一 `Key`（未指定時は `Name`）のアクティブタスクに対し、`ConflictAllow` / `ConflictReplace` / `ConflictIgnore` を選択可能。
- **待機と実行のキャンセル分離**: `Task.Wait(ctx)` / `Queue.Wait(ctx, m)` の `ctx` キャンセルは待機のみを中断し、タスク実行自体は `Task.Cancel(cause)` / `WithTaskContext(ctx)` で制御。
- **スロット保持（Slot Retention）**: 実行中タスクがキャンセルされても、実行関数 `fn` が実際に終了するまで同時実行スロットを解放しない。
- **タイムアウトと panic 回復**: 実行開始時点から計測するタイムアウト（明示 `0` 指定時は実行前に `*TaskTimeoutError` でキャンセル）と、`recover()` による `*PanicError` 変換。
- **状態観測**: 不変コピーを返す `Snapshot()` と、ロック外通知・panic 隔離対応の `Subscribe()`。

## クイックスタート

```go
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/tai-kun/taskqueue"
)

func main() {
	q := taskqueue.New(
		taskqueue.WithConcurrency(2),
		taskqueue.WithDefaultTimeout(5*time.Second),
	)

	t := taskqueue.Add(q, func(ctx context.Context) (string, error) {
		return "done", nil
	}, taskqueue.WithName("example"), taskqueue.WithPriority(10))

	val, err := t.Wait(context.Background())
	if err != nil {
		panic(err)
	}
	fmt.Println(val)
}
```

## 開発コマンド

```sh
mise run test           # go test -race ./...
mise run vet            # go vet ./...
mise run lint           # golangci-lint run
mise run nilaway        # nilaway ./...
mise run declscope      # declscope ./...
mise run vuln           # govulncheck ./...
mise run mutate         # gremlins unleash ./...
mise run check          # 全 Go チェック + actionlint + gitleaks
mise run website:check  # website/ の検証・ビルド
```
