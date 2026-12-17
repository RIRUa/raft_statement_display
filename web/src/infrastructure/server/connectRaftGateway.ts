import {
  Code,
  ConnectError,
  createClient,
  type Client,
} from "@connectrpc/connect";
import { createConnectTransport } from "@connectrpc/connect-web";
import { timestampMs } from "@bufbuild/protobuf/wkt";
import { AppError, type ErrorCode } from "@/application/errors";
import type { Fault, NodeRef, RaftGateway } from "@/application/ports";
import type { EventType, NodeStatus, RaftEvent, Role } from "@/domain/cluster";
import { ClusterService } from "@/gen/raft/v1/cluster_pb";
import { KvService } from "@/gen/raft/v1/kv_pb";
import {
  EventType as PbEventType,
  ObserverService,
  Role as PbRole,
  type NodeStatus as PbStatus,
  type RaftEvent as PbEvent,
} from "@/gen/raft/v1/observer_pb";

const PROBE_MS = 1_000;
const COMMAND_MS = 4_000;

interface Clients {
  observer: Client<typeof ObserverService>;
  cluster: Client<typeof ClusterService>;
  kv: Client<typeof KvService>;
}

/** Connect プロトコルによる RaftGateway。protobuf の型はこの外に出さない。 */
export class ConnectRaftGateway implements RaftGateway {
  private readonly clients = new Map<string, Clients>();

  private at(address: string): Clients {
    let c = this.clients.get(address);
    if (!c) {
      const transport = createConnectTransport({
        baseUrl: address,
        useBinaryFormat: true,
      });
      c = {
        observer: createClient(ObserverService, transport),
        cluster: createClient(ClusterService, transport),
        kv: createClient(KvService, transport),
      };
      this.clients.set(address, c);
    }
    return c;
  }

  async status(address: string): Promise<NodeStatus> {
    const r = await translate(
      this.at(address).observer.getStatus({}, { timeoutMs: PROBE_MS }),
    );
    if (!r.status) throw new AppError("unavailable", "状態が空です");
    return toStatus(r.status);
  }

  async *watch(address: string, signal: AbortSignal) {
    for await (const r of this.at(address).observer.watch({}, { signal })) {
      if (r.payload.case === "status") {
        yield { kind: "status" as const, status: toStatus(r.payload.value) };
      } else if (r.payload.case === "event") {
        const event = toEvent(r.payload.value);
        if (event) yield { kind: "event" as const, event };
      }
    }
  }

  async setFault(address: string, fault: Fault): Promise<void> {
    await translate(
      this.at(address).observer.setFault({ fault }, { timeoutMs: COMMAND_MS }),
    );
  }

  async addMember(leader: string, node: NodeRef): Promise<void> {
    await translate(
      this.at(leader).cluster.addMember(
        { id: node.id, address: node.address },
        { timeoutMs: COMMAND_MS },
      ),
    );
  }

  async removeMember(leader: string, id: string): Promise<void> {
    await translate(
      this.at(leader).cluster.removeMember({ id }, { timeoutMs: COMMAND_MS }),
    );
  }

  async put(leader: string, key: string, value: string) {
    const r = await translate(
      this.at(leader).kv.put({ key, value }, { timeoutMs: COMMAND_MS }),
    );
    return { index: Number(r.index) };
  }

  async delete(leader: string, key: string) {
    const r = await translate(
      this.at(leader).kv.delete({ key }, { timeoutMs: COMMAND_MS }),
    );
    return { index: Number(r.index) };
  }

  async get(leader: string, key: string) {
    const r = await translate(
      this.at(leader).kv.get({ key }, { timeoutMs: COMMAND_MS }),
    );
    return { found: r.found, value: r.value };
  }
}

async function translate<T>(call: Promise<T>): Promise<T> {
  try {
    return await call;
  } catch (e) {
    throw toAppError(ConnectError.from(e));
  }
}

function toAppError(e: ConnectError): AppError {
  const make = (code: ErrorCode, message: string) => new AppError(code, message);
  switch (e.code) {
    case Code.InvalidArgument:
      return make("invalid", e.rawMessage);
    case Code.FailedPrecondition:
      // 詳細が付くのは NotLeaderDetail だけ。
      return e.details.length > 0
        ? make("noLeader", "Leader が交代しました。もう一度試してください")
        : make("invalid", e.rawMessage);
    case Code.PermissionDenied:
      return make("forbidden", e.rawMessage);
    case Code.NotFound:
      return make("notFound", e.rawMessage);
    case Code.AlreadyExists:
      return make("alreadyExists", e.rawMessage);
    case Code.Aborted:
      return make("conflict", e.rawMessage);
    case Code.DeadlineExceeded:
      return make(
        "timeout",
        "時間内に過半数の合意を得られませんでした（後から反映される可能性があります）",
      );
    default:
      return make("unavailable", "ノードに接続できません");
  }
}

const roles: Record<PbRole, Role> = {
  [PbRole.UNSPECIFIED]: "follower",
  [PbRole.FOLLOWER]: "follower",
  [PbRole.CANDIDATE]: "candidate",
  [PbRole.LEADER]: "leader",
};

const eventTypes: Record<PbEventType, EventType | null> = {
  [PbEventType.UNSPECIFIED]: null,
  [PbEventType.ELECTION_STARTED]: "electionStarted",
  [PbEventType.VOTE_GRANTED]: "voteGranted",
  [PbEventType.VOTE_DENIED]: "voteDenied",
  [PbEventType.VOTE_RECEIVED]: "voteReceived",
  [PbEventType.BECAME_LEADER]: "becameLeader",
  [PbEventType.STEPPED_DOWN]: "steppedDown",
  [PbEventType.COMMITTED]: "committed",
  [PbEventType.LOG_TRUNCATED]: "logTruncated",
  [PbEventType.FAULT_CHANGED]: "faultChanged",
  [PbEventType.REQUEST_VOTE_SENT]: "requestVoteSent",
  [PbEventType.APPEND_ENTRIES_SENT]: "appendEntriesSent",
  [PbEventType.RPC_DROPPED]: "rpcDropped",
  [PbEventType.MEMBER_ADDED]: "memberAdded",
  [PbEventType.MEMBER_PROMOTED]: "memberPromoted",
  [PbEventType.MEMBER_REMOVED]: "memberRemoved",
};

function toStatus(s: PbStatus): NodeStatus {
  return {
    id: s.id,
    role: roles[s.role],
    term: Number(s.term),
    votedFor: s.votedFor,
    leaderId: s.leaderId,
    commitIndex: Number(s.commitIndex),
    lastLogIndex: Number(s.lastLogIndex),
    electionTimeoutMs: s.electionTimeoutMs,
    electionRemainingMs: s.electionRemainingMs,
    votes: s.votes,
    logTail: s.logTail.map((e) => ({
      index: Number(e.index),
      term: Number(e.term),
      description: e.description,
    })),
    stopped: s.fault?.stopped ?? false,
    isolated: s.fault?.isolated ?? false,
    members: s.members.map((m) => ({
      id: m.id,
      address: m.address,
      voter: m.voter,
    })),
  };
}

function toEvent(e: PbEvent): RaftEvent | null {
  const type = eventTypes[e.type];
  if (!type) return null; // 新しいサーバーが送る未知のイベントは無視する
  return {
    seq: Number(e.seq),
    timeMs: e.time ? timestampMs(e.time) : Date.now(),
    nodeId: e.nodeId,
    term: Number(e.term),
    type,
    peerId: e.peerId,
    index: Number(e.index),
    entryCount: e.entryCount,
  };
}
