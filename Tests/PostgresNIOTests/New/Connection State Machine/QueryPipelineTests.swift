import Logging
import NIOCore
import NIOEmbedded
@testable import PostgresNIO
import Testing

@Suite struct QueryPipelineStateMachineTests {
    private func ready(depth: Int = 2) -> ConnectionStateMachine {
        var state = ConnectionStateMachine(requireBackendKeyData: false, maximumPipelineDepth: depth)
        _ = state.connected(tls: .disable)
        _ = state.provideAuthenticationContext(AuthContext(username: "test", password: nil, database: nil))
        _ = state.authenticationMessageReceived(.ok)
        #expect(state.readyForQueryReceived(.idle) == .fireEventReadyForQuery)
        return state
    }

    private func request(_ query: PostgresQuery) -> ExtendedQueryContext {
        let promise = EmbeddedEventLoop().makePromise(of: PSQLRowStream.self)
        promise.fail(PSQLError.uncleanShutdown) // Actions are inspected, not executed.
        return ExtendedQueryContext(query: query, logger: .psqlTest, promise: promise)
    }

    private func finish(_ state: inout ConnectionStateMachine, status: PostgresBackendMessage.TransactionState = .idle)
        -> ConnectionStateMachine.ConnectionAction
    {
        _ = state.parseCompleteReceived()
        _ = state.parameterDescriptionReceived(.init(dataTypes: []))
        _ = state.noDataReceived()
        _ = state.bindCompleteReceived()
        _ = state.commandCompletedReceived("UPDATE 1")
        return state.readyForQueryReceived(status)
    }

    @Test func backpressureAndRefill() {
        var state = self.ready()
        let queries = (0..<4).map { token -> PostgresQuery in
            let query: PostgresQuery = "SELECT \(token)"
            return query.pipelined()
        }
        _ = state.channelWritabilityChanged(isWritable: false)
        for query in queries {
            #expect(state.enqueue(task: .extendedQuery(self.request(query))) == .wait)
        }
        #expect(state.nextPipelinedQuery() == nil)
        _ = state.channelWritabilityChanged(isWritable: true)
        #expect(state.resumePendingWrites() == .sendParseDescribeBindExecuteSync(queries[0]))
        #expect(state.nextPipelinedQuery() == queries[1])
        #expect(state.nextPipelinedQuery() == nil)
        _ = state.channelWritabilityChanged(isWritable: false)
        #expect(self.finish(&state) == .wait)
        #expect(state.nextPipelinedQuery() == nil)
        _ = state.channelWritabilityChanged(isWritable: true)
        #expect(state.nextPipelinedQuery() == queries[2])
        #expect(self.finish(&state) == .wait)
        #expect(state.nextPipelinedQuery() == queries[3])
        #expect(self.finish(&state) == .wait)
        #expect(self.finish(&state) == .fireEventReadyForQuery)
    }

    @Test func barriersAndTransactionStatus() {
        var state = self.ready()
        let marked = PostgresQuery(stringLiteral: "SELECT 1").pipelined()
        let begin: PostgresQuery = "BEGIN"
        let rollback: PostgresQuery = "ROLLBACK"
        for query in [marked, begin, marked, marked, rollback, marked, marked] {
            _ = state.enqueue(task: .extendedQuery(self.request(query)))
        }
        #expect(state.nextPipelinedQuery() == nil)
        #expect(self.finish(&state) == .sendParseDescribeBindExecuteSync(begin))
        #expect(state.nextPipelinedQuery() == nil)
        #expect(self.finish(&state, status: .inTransaction) == .sendParseDescribeBindExecuteSync(marked))
        #expect(state.nextPipelinedQuery() == nil)
        #expect(self.finish(&state, status: .inFailedTransaction) == .sendParseDescribeBindExecuteSync(marked))
        #expect(state.nextPipelinedQuery() == nil)
        #expect(self.finish(&state, status: .inFailedTransaction) == .sendParseDescribeBindExecuteSync(rollback))
        #expect(self.finish(&state) == .sendParseDescribeBindExecuteSync(marked))
        #expect(state.nextPipelinedQuery() == marked)
    }

    @Test func cancellationPreservesWireOrder() {
        var state = self.ready()
        let query = PostgresQuery(stringLiteral: "SELECT 1").pipelined()
        let requests = (0..<4).map { _ in self.request(query) }
        for request in requests { _ = state.enqueue(task: .extendedQuery(request)) }
        #expect(state.nextPipelinedQuery() == query)
        for i in [1, 2] {
            guard case .unnamed(_, let promise) = requests[i].query else { fatalError("Expected query") }
            #expect(state.cancelQuery(requests[i]) == .failQuery(promise, with: .queryCancelled, cleanupContext: nil))
            #expect(state.cancelQuery(requests[i]) == .wait)
        }
        #expect(state.nextPipelinedQuery() == nil)
        #expect(self.finish(&state) == .wait)
        #expect(state.nextPipelinedQuery() == query)
        #expect(state.parseCompleteReceived() == .wait)
        #expect(state.parameterDescriptionReceived(.init(dataTypes: [])) == .wait)
        #expect(state.noDataReceived() == .wait)
        #expect(state.bindCompleteReceived() == .wait)
        #expect(state.commandCompletedReceived("UPDATE 1") == .wait)
        #expect(state.readyForQueryReceived(.idle) == .wait)
        #expect(self.finish(&state) == .fireEventReadyForQuery)
    }

    @Test func disconnectFailsOnlyOutstandingConsumers() {
        var state = self.ready(depth: 3)
        let query = PostgresQuery(stringLiteral: "SELECT 1").pipelined()
        let requests = (0..<4).map { _ in self.request(query) }
        for request in requests { _ = state.enqueue(task: .extendedQuery(request)) }
        #expect(state.nextPipelinedQuery() == query)
        #expect(state.nextPipelinedQuery() == query)
        _ = state.cancelQuery(requests[1])
        guard case .failQuery(_, _, let cleanup?) = state.closed() else {
            Issue.record("Missing connection cleanup")
            return
        }
        #expect(cleanup.tasks.count == 2)
        for (task, request) in zip(cleanup.tasks, requests.dropFirst(2)) {
            if case .extendedQuery(let other) = task {
                #expect(other === request)
            } else {
                Issue.record("Unexpected task")
            }
        }
        #expect(state.nextPipelinedQuery() == nil)
    }
}
