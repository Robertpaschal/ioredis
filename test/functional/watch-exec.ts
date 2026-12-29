import Redis from "../../lib/Redis";
import { WatchError } from "../../lib/errors";
import { expect } from "chai";

describe("watch-exec", () => {
  it("should support watch/exec transactions", () => {
    const redis1 = new Redis();
    return redis1
      .watch("watchkey")
      .then(() => {
        return redis1.multi().set("watchkey", "1").exec();
      })
      .then(function (result) {
        expect(result.length).to.eql(1);
        expect(result[0]).to.eql([null, "OK"]);
      });
  });

  it("should support watch/exec transaction rollback", () => {
    const redis1 = new Redis();
    const redis2 = new Redis();
    return redis1
      .watch("watchkey")
      .then(() => {
        return redis2.set("watchkey", "2");
      })
      .then(() => {
        return redis1.multi().set("watchkey", "1").exec();
      })
      .then(function (result) {
        expect(result).to.be.null;
      });
  });

  describe("reconnect", () => {
    let redis: Redis;
    let other: Redis;

    beforeEach(async () => {
      redis = new Redis({ retryStrategy: () => 10 });
      other = new Redis();
      redis.on("error", () => {});
      await other.set("watchkey", "100");
    });

    afterEach(() => {
      redis.disconnect();
      other.disconnect();
    });

    async function dropConnection() {
      const id = await redis.client("ID");
      const reconnected = new Promise((resolve) =>
        redis.once("ready", resolve)
      );
      await other.client("KILL", "ID", id);
      await reconnected;
    }

    async function getError(promise: Promise<unknown>) {
      return promise.then(
        () => null,
        (err: Error) => err
      );
    }

    it("rejects the transaction when the connection that held the WATCH is lost", async () => {
      await redis.watch("watchkey");
      await dropConnection();
      await other.set("watchkey", "50");

      const err = await getError(redis.multi().set("watchkey", "90").exec());
      expect(err).to.be.instanceOf(WatchError);
      expect(await other.get("watchkey")).to.eql("50");
    });

    it("rejects a transaction without pipelining as well", async () => {
      await redis.watch("watchkey");
      await dropConnection();
      await other.set("watchkey", "50");

      expect(await getError(redis.multi({ pipeline: false }))).to.be.instanceOf(
        WatchError
      );
      expect(await other.get("watchkey")).to.eql("50");
    });

    it("rejects only one transaction, so a retry with a fresh WATCH works", async () => {
      await redis.watch("watchkey");
      await dropConnection();
      await getError(redis.multi().set("watchkey", "90").exec());

      await redis.watch("watchkey");
      expect(await redis.multi().set("watchkey", "40").exec()).to.eql([
        [null, "OK"],
      ]);
      expect(await other.get("watchkey")).to.eql("40");
    });

    it("runs the transaction when the WATCH was cleared before the connection was lost", async () => {
      await redis.watch("watchkey");
      await redis.unwatch();
      await dropConnection();
      expect(await redis.multi().set("watchkey", "1").exec()).to.eql([
        [null, "OK"],
      ]);

      await redis.watch("watchkey");
      await redis.multi().set("watchkey", "2").exec();
      await dropConnection();
      expect(await redis.multi().set("watchkey", "3").exec()).to.eql([
        [null, "OK"],
      ]);
    });

    it("keeps a WATCH that is resent on the new connection", async () => {
      await redis.ping();
      const reconnected = new Promise((resolve) =>
        redis.once("ready", resolve)
      );
      // The socket goes away before the server can answer this WATCH, so
      // it is only established by the resend after the reconnect.
      const watch = redis.watch("watchkey");
      redis.stream.destroy();
      await reconnected;
      await watch;

      expect(await redis.multi().set("watchkey", "1").exec()).to.eql([
        [null, "OK"],
      ]);

      await redis.watch("watchkey");
      await other.set("watchkey", "50");
      expect(await redis.multi().set("watchkey", "1").exec()).to.eql(null);
    });
  });
});
