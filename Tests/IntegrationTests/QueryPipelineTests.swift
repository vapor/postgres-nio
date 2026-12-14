import Logging
import NIOCore
@testable import PostgresNIO
import Testing

// Installed after authentication. A full query through Sync is one outbound write.
private final class QueryWrites: ChannelOutboundHandler {
    typealias OutboundIn = ByteBuffer
    private(set) var count = 0
    var failSecondWrite = false
    var onSecondWrite: EventLoopPromise<Void>?
    var holdUntil: EventLoopFuture<Void>?

    func write(context: ChannelHandlerContext, data: NIOAny, promise: EventLoopPromise<Void>?) {
        self.count += 1
        if self.count == 2 {
            if self.failSecondWrite {
                promise?.fail(ChannelError.ioOnClosedChannel)
                return
            }
            self.onSecondWrite?.succeed(())
        }
        if let gate = self.holdUntil {
            let bound = NIOLoopBound(context, eventLoop: context.eventLoop)
            let bytes = self.unwrapOutboundIn(data)
            gate.whenSuccess {
                bound.value.writeAndFlush(NIOAny(bytes), promise: promise)
            }
        } else {
            context.write(data, promise: promise)
        }
    }
}

@Suite struct QueryPipelineIntegrationTests {
    private var options: PostgresConnection.Configuration.Options {
        var options = PostgresConnection.Configuration.Options()
        options.maximumPipelineDepth = 8
        return options
    }

    private static func submit(_ query: PostgresQuery, on connection: PostgresConnection)
        -> EventLoopFuture<PostgresQueryResult>
    {
        connection.query(query.pipelined(), logger: .psqlTest)
    }

    @Test(arguments: [1, 2, 4, 8])
    func boundedWritesAndRouting(depth: Int) async throws {
        var options = PostgresConnection.Configuration.Options()
        #expect(options.maximumPipelineDepth == 1)
        if depth != 1 { options.maximumPipelineDepth = depth }
        try await withConnection(options: options) { connection in
            // No inbound events can run until this event-loop turn returns.
            let (count, futures) = try await connection.eventLoop.submit {
                let wire = QueryWrites()
                try connection.channel.pipeline.syncOperations.addHandler(wire, position: .first)
                let queries = (0..<40).map { token in
                    Self.submit("SELECT \(token)::bigint", on: connection)
                }
                return (wire.count, queries)
            }.get()
            #expect(count == depth)
            for (token, future) in futures.enumerated() {
                let result = try await future.get()
                #expect(result.count == 1)
                #expect(try result[0].decode(Int.self, context: .default) == token)
            }
        }
    }

    @Test func barriers() async throws {
        try await withConnection(options: self.options) { connection in
            let prepared = try await connection.prepare(query: "SELECT 42").get()
            let (count, results, statement) = try await connection.eventLoop.submit {
                let wire = QueryWrites()
                try connection.channel.pipeline.syncOperations.addHandler(wire, position: .first)
                let first = Self.submit("SELECT 1", on: connection)
                let second = Self.submit("SELECT 2", on: connection)
                let statement = prepared.execute()
                let third = Self.submit("SELECT 3", on: connection)
                return (wire.count, [first, second, third], statement)
            }.get()
            #expect(count == 2)
            let rows = try await statement.get()
            #expect(try rows[0].decode(Int.self, context: .default) == 42)
            for (index, future) in results.enumerated() {
                let result = try await future.get()
                #expect(try result[0].decode(Int.self, context: .default) == index + 1)
            }
            try await prepared.deallocate().get()

            let (writes, batch) = try await connection.eventLoop.submit {
                let wire = QueryWrites()
                try connection.channel.pipeline.syncOperations.addHandler(wire, position: .first)
                let batch: [EventLoopFuture<PostgresQueryResult>] = [
                    connection.query("BEGIN", logger: .psqlTest),
                    Self.submit("SELECT 1", on: connection),
                    Self.submit("SELECT 2", on: connection),
                    connection.query("ROLLBACK", logger: .psqlTest),
                ]
                return (wire.count, batch)
            }.get()
            #expect(writes == 1)
            _ = try await EventLoopFuture.whenAllSucceed(batch, on: connection.eventLoop).get()
        }
    }

    @Test func cancellationAndServerErrors() async throws {
        try await withConnection(options: self.options) { connection in
            let (cancelled, failed, following) = try await connection.eventLoop.submit {
                let handler = try connection.channel.pipeline.syncOperations.handler(type: PostgresChannelHandler.self)
                let slow = Self.submit("SELECT 1 FROM pg_sleep(0.02)", on: connection)
                let invalid = Self.submit("SELECT 1 / 0", on: connection)
                let next = Self.submit("SELECT 42", on: connection)
                handler.cancel()
                return (slow, invalid, next)
            }.get()
            do {
                _ = try await cancelled.get()
                Issue.record("Expected cancellation")
            } catch let error as PSQLError {
                #expect(error.code == .queryCancelled)
            }
            do {
                _ = try await failed.get()
                Issue.record("Expected division by zero")
            } catch let error as PSQLError {
                #expect(error.serverInfo?[.sqlState] == "22012")
            }
            let rows = try await following.get()
            #expect(try rows[0].decode(Int.self, context: .default) == 42)
            let reused = try await Self.submit("SELECT 43", on: connection).get()
            #expect(try reused[0].decode(Int.self, context: .default) == 43)
        }
    }

    @Test func cancellingMiddleTaskLeavesNeighboursIntact() async throws {
        try await withConnection(options: self.options) { connection in
            let submitted = connection.eventLoop.makePromise(of: Void.self)
            let release = connection.eventLoop.makePromise(of: Void.self)
            try await connection.eventLoop.submit {
                let wire = QueryWrites()
                wire.onSecondWrite = submitted
                wire.holdUntil = release.futureResult
                try connection.channel.pipeline.syncOperations.addHandler(wire, position: .first)
            }.get()

            let first = Self.submit("SELECT 1", on: connection)
            let middle = Task {
                let query: PostgresQuery = "SELECT generate_series(1, 1000)"
                return try await connection.query(query.pipelined(), logger: .psqlTest).collect()
            }
            try await submitted.futureResult.get()
            let last = Self.submit("SELECT 3", on: connection)
            middle.cancel()
            release.succeed(())

            do {
                _ = try await middle.value
                Issue.record("Expected task cancellation")
            } catch let error as PSQLError {
                #expect(error.code == .queryCancelled)
            } catch is CancellationError {
                // Cancellation raced with handing the sequence to the caller.
            }
            let a = try await first.get()
            let b = try await last.get()
            #expect(try a[0].decode(Int.self, context: .default) == 1)
            #expect(try b[0].decode(Int.self, context: .default) == 3)
        }
    }

    @Test func earlyStreamExitDrainsBeforeNextQuery() async throws {
        try await withConnection(options: self.options) { connection in
            let many: PostgresQuery = "SELECT generate_series(1, 50000)"
            let rows = try await connection.query(many.pipelined(), logger: .psqlTest)
            let next = Self.submit("SELECT 99", on: connection)
            for try await row in rows {
                #expect(try row.decode(Int.self, context: .default) == 1)
                break
            }
            let result = try await next.get()
            #expect(try result[0].decode(Int.self, context: .default) == 99)
        }
    }

    @Test func reuseRequiresIdleTransactionAndDrainedReplies() async throws {
        try await withConnection(options: self.options) { connection in
            let begin: EventLoopFuture<PostgresQueryResult> = connection.query("BEGIN", logger: .psqlTest)
            _ = try await begin.get()
            #expect(try await !connection.waitForReadyForQuery().get())
            let rollback: EventLoopFuture<PostgresQueryResult> = connection.query("ROLLBACK", logger: .psqlTest)
            _ = try await rollback.get()
            #expect(try await connection.waitForReadyForQuery().get())
            let (query, drained) = try await connection.eventLoop.submit {
                let query = Self.submit("SELECT 1 FROM pg_sleep(0.01)", on: connection)
                let handler = try connection.channel.pipeline.syncOperations.handler(type: PostgresChannelHandler.self)
                handler.cancel()
                return (query, connection.waitForReadyForQuery())
            }.get()
            await #expect(throws: PSQLError.self) { try await query.get() }
            #expect(try await drained.get())
            try await connection.close()
            #expect(try await !connection.waitForReadyForQuery().get())
        }
    }

    @Test func gracefulCloseDrainsQueue() async throws {
        try await withConnection(options: self.options) { connection in
            let results = (0..<24).map { Self.submit("SELECT \($0)::bigint", on: connection) }
            try await connection.closeGracefully()
            for (token, future) in results.enumerated() {
                let rows = try await future.get()
                #expect(try rows[0].decode(Int.self, context: .default) == token)
            }
        }
    }

    @Test func writeFailureClosesThePipeline() async throws {
        try await withConnection(options: self.options) { connection in
            let results = try await connection.eventLoop.submit {
                let wire = QueryWrites()
                wire.failSecondWrite = true
                try connection.channel.pipeline.syncOperations.addHandler(wire, position: .first)
                return (0..<3).map { Self.submit("SELECT \($0)::bigint", on: connection) }
            }.get()
            for result in results {
                await #expect(throws: PSQLError.self) { try await result.get() }
            }
            try await connection.closeFuture.get()
        }
    }

    @Test func immediateCloseFailsSentAndUnsentQueries() async throws {
        try await withConnection(options: self.options) { connection in
            let results = try await connection.eventLoop.submit {
                let results = (0..<16).map { _ in Self.submit("SELECT 1 FROM pg_sleep(0.01)", on: connection) }
                let _: EventLoopFuture<Void> = connection.close()
                return results
            }.get()
            for result in results {
                await #expect(throws: PSQLError.self) { try await result.get() }
            }
            try await connection.closeFuture.get()
            await #expect(throws: PSQLError.self) { try await Self.submit("SELECT 1", on: connection).get() }
        }
    }
}
