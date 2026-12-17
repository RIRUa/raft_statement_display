# raft_statement_display

Go で一から実装した Raft クラスタを Kubernetes 上で動かし、選挙やログ複製をブラウザでリアルタイムに観察するアプリです。

## 使い方

```sh
mise install

# Kubernetes（kind）で動かす。Docker が必要
mise run k8s:up      # クラスタ作成・ビルド・デプロイ（更新時も同じ）
mise run k8s:open    # http://localhost:3100
mise run k8s:down    # クラスタごと削除

# Kubernetes を使わずに動かす
mise run dev         # http://localhost:3100
```

`k8s:*` は `.kube/config` だけを使い、普段の kubeconfig には触れません。
他に `mise run gen`（proto からコード生成）と `mise run test` があります。

## 試せること

| 操作 | 起きること |
|---|---|
| Leader を「停止」 | 選挙タイムアウト（1.5〜3 秒）の後、別のノードが Leader になる |
| Leader を「分断」 | 「旧 Leader」が残ったまま、多数派で新しい Leader が選ばれる。再接続すると退任する |
| 3 台を「停止」 | 過半数を失い、書き込みが失敗する。選挙が繰り返され term だけが増える |
| 「ノードを追加」 | Pod が増え、Learner としてログに追いついた後、投票メンバーに昇格する |
| 「末尾を削除」 | クラスタから外してから Pod を止める。Leader なら交代も起きる |
| `kubectl delete pod` | 再作成された Pod が WAL から状態を復元し、追いつく |

ノード間の通信は実際には数 ms です。画面の点の動きは、見やすいように引き延ばしています。

## 構成

```
ブラウザ ──SSE / HTTP──> Next.js（bun）──Connect──> Raft ノード × N（StatefulSet）
                             └─ scale サブリソース ─> Kubernetes API
```

どちらも Clean Architecture で、依存は内側にだけ向きます（テストで検査しています）。

| 層 | `app/internal`（Go） | `web/src`（TypeScript） |
|---|---|---|
| domain | 時刻も I/O も持たない Raft の状態機械、KV | 観測状態のモデルと判定 |
| usecase / application | 実行ループ、KV、観測とポート | 操作・監視の手順とポート |
| adapter / infrastructure | Connect、WAL、protobuf 変換 | Connect、K8s API、SSE |
| 外側 | `infrastructure/config`、`cmd/raftnode` | `presentation`（Jotai）、`app`（組み立て） |

`proto/` が API と WAL の形式の定義、`manifest/` が Kubernetes のマニフェストです。

## Raft の実装範囲

実装済み: 選挙、ログ複製、WAL による永続化、ReadIndex による線形化可能な読み取り、
1 台ずつの構成変更（Learner を経由）、Leader 健在時の投票要求の無視。

未実装:

- **スナップショット**: ログと WAL は増え続け、新しいノードは全ログを受け取る
- **PreVote**: 分断されたノードが復帰すると、上がった term のために再選挙が起きることがある
- **リクエストの重複排除**: タイムアウトした書き込みは、後から反映されることがある

## 注意

- API にも画面にも認証がありません。NetworkPolicy で Pod 間の通信は絞っていますが、外部に公開しないでください。
- `kubectl apply -k manifest` を直接再実行すると台数が 5 に戻り、追加したノードが Pod とディスクごと消えます。更新には `mise run k8s:up` を使ってください。
- 投票メンバーは 3 台（初期構成の過半数）より減らせません。上限は `RAFT_MAX_NODES`（既定 9）です。
