import type { NodeCondition, RaftEvent } from "@/domain/cluster";

export const conditionLabels: Record<NodeCondition, string> = {
  leader: "Leader",
  candidate: "Candidate",
  follower: "Follower",
  learner: "Learner",
  outsider: "未参加",
  stopped: "停止",
  unreachable: "接続不可",
};

/** 色だけに頼らず状態を見分けるための記号。 */
export const conditionIcons: Record<NodeCondition, string> = {
  leader: "★",
  candidate: "✋",
  follower: "●",
  learner: "◌",
  outsider: "○",
  stopped: "■",
  unreachable: "✕",
};

export function describeEvent(e: RaftEvent): string {
  switch (e.type) {
    case "electionStarted":
      return "選挙を開始し、Candidate になった";
    case "voteGranted":
      return `${e.peerId} に投票した`;
    case "voteDenied":
      return `${e.peerId} への投票を拒否した`;
    case "voteReceived":
      return `${e.peerId} から票を得た`;
    case "becameLeader":
      return "過半数の票を得て Leader になった";
    case "steppedDown":
      return "Follower に戻った";
    case "committed":
      return `index ${e.index} までコミットした`;
    case "logTruncated":
      return `index ${e.index} 以降の未コミットログを破棄した`;
    case "faultChanged":
      return "障害状態が変わった";
    case "memberAdded":
      return `${e.peerId} を Learner として追加した`;
    case "memberPromoted":
      return `${e.peerId} を投票メンバーに昇格させた`;
    case "memberRemoved":
      return `${e.peerId} をクラスタから外した`;
    case "requestVoteSent":
    case "appendEntriesSent":
    case "rpcDropped":
      return e.type;
  }
}
