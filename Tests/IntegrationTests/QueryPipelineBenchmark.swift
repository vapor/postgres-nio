#if POSTGRES_NIO_PIPELINE_BENCHMARK
import Foundation
import Logging
import NIOCore
import NIOPosix
@testable import PostgresNIO
import XCTest

// Delay each complete query independently before it reaches the socket. Timers
// overlap, so a connection can have many requests in transit during one RTT.
private final class QueryDelay: ChannelOutboundHandler {
    typealias OutboundIn = ByteBuffer
    typealias OutboundOut = ByteBuffer

    private let delay: TimeAmount

    init(milliseconds: Int) {
        self.delay = .milliseconds(Int64(milliseconds))
    }

    func write(context: ChannelHandlerContext, data: NIOAny, promise: EventLoopPromise<Void>?) {
        let bytes = self.unwrapOutboundIn(data)
        let bound = NIOLoopBound(context, eventLoop: context.eventLoop)
        context.eventLoop.scheduleTask(in: self.delay) {
            bound.value.writeAndFlush(NIOAny(bytes), promise: promise)
        }
    }
}

final class QueryPipelineBenchmark: XCTestCase {
    private let loop = MultiThreadedEventLoopGroup.singleton.next()

    private func connect(depth: Int, delayMS: Int) throws -> PostgresConnection {
        var config = PostgresConnection.Configuration(
            host: "127.0.0.1",
            port: env("POSTGRES_PORT").flatMap(Int.init) ?? 5432,
            username: env("POSTGRES_USER") ?? "test_username",
            password: env("POSTGRES_PASSWORD") ?? "test_password",
            database: env("POSTGRES_DB") ?? "test_database",
            tls: .disable
        )
        config.options.maximumPipelineDepth = depth
        let connection = try PostgresConnection.connect(
            on: self.loop, configuration: config, id: 0, logger: .psqlTest
        ).wait()
        self.addTeardownBlock { try connection.close().wait() }
        try self.loop.submit {
            let pipeline = connection.channel.pipeline.syncOperations
            if delayMS > 0 {
                try pipeline.addHandler(QueryDelay(milliseconds: delayMS), position: .first)
            }
        }.wait()
        return connection
    }

    func testThroughput() throws {
        let delayMS = try Self.setting("PIPELINE_RTT_MS", default: 140, range: 0...2000)
        let sleepMS = try Self.setting("PIPELINE_SLEEP_MS", default: 0, range: 0...100)
        let rounds = try Self.setting("PIPELINE_ROUNDS", default: 16, range: 1...1000)
        let sleep = Double(sleepMS) / 1000
        print("mode,connections,depth,rtt_ms,sleep_ms,queries,elapsed_ms,qps,p50_ms,p95_ms,p99_ms")
        for depth in [1, 4, 8] {
            var connections: [PostgresConnection] = []
            for count in [1, 3, 6] {
                while connections.count < count {
                    connections.append(try self.connect(depth: depth, delayMS: delayMS))
                }
                _ = try self.run(connections, depth: depth, rounds: 1, sleep: sleep)
                let start = NIODeadline.now()
                let samples = try self.run(connections, depth: depth, rounds: rounds, sleep: sleep)
                let elapsed = Double((NIODeadline.now() - start).nanoseconds) / 1e6
                XCTAssertEqual(samples.count, count * depth * rounds)
                let sorted = samples.sorted()
                let percentiles = [50, 95, 99].map { sorted[($0 * sorted.count - 1) / 100] }
                let metrics = ([elapsed, 1000 * Double(samples.count) / elapsed] + percentiles)
                    .map { String(format: "%.2f", $0) }.joined(separator: ",")
                let mode = depth > 1 ? "pipeline" : "stock"
                print("\(mode),\(count),\(depth),\(delayMS),\(sleepMS),\(samples.count),\(metrics)")
            }
            for connection in connections { try connection.close().wait() }
        }
    }

    private static func setting(_ name: String, default fallback: Int, range: ClosedRange<Int>) throws -> Int {
        guard let value = env(name) else { return fallback }
        return try XCTUnwrap(Int(value).flatMap { range.contains($0) ? $0 : nil }, "Invalid \(name)")
    }

    // Each slot issues a replacement as soon as its own response completes.
    // No batch barrier, pool checkout or connection setup in the timed interval.
    private func run(
        _ connections: [PostgresConnection], depth: Int, rounds: Int, sleep: Double
    ) throws -> [Double] {
        let jobs = connections.enumerated().flatMap { index, connection in
            (0..<depth).map { slot in
                let base = (index * depth + slot) * rounds
                return connection.eventLoop.flatSubmit {
                    let samples = NIOLoopBoundBox([Double](), eventLoop: connection.eventLoop)
                    var chain = connection.eventLoop.makeSucceededVoidFuture()
                    for offset in 0..<rounds {
                        let token = base + offset
                        chain = chain.flatMap {
                            let start = NIODeadline.now()
                            let query: PostgresQuery = "SELECT \(token)::bigint FROM pg_sleep(\(sleep))"
                            return connection.query(query.pipelined(), logger: .psqlTest).flatMapThrowing { result in
                                guard result.count == 1, try result[0].decode(Int.self, context: .default) == token else {
                                    throw MisroutedResult()
                                }
                                samples.value.append(Double((NIODeadline.now() - start).nanoseconds) / 1e6)
                            }
                        }
                    }
                    return chain.map { samples.value }
                }
            }
        }
        return try EventLoopFuture.whenAllSucceed(jobs, on: self.loop).wait().flatMap { $0 }
    }

    private struct MisroutedResult: Error {}
}
#endif
