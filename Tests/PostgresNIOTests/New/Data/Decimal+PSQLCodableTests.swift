import Testing
import NIOCore
@testable import PostgresNIO

#if canImport(FoundationEssentials)
    import FoundationEssentials
#else
    import Foundation
#endif

@Suite
struct Decimal_PSQLCodableTests {
    @Test func roundTrip() throws {
        let values: [Decimal] = [1.1, .pi, -5e-12, 0.00000080216390553684]

        for value in values {
            var buffer = ByteBuffer()
            value.encode(into: &buffer, context: .default)
            #expect(Decimal.psqlType == .numeric)

            let result = try Decimal(from: &buffer, type: .numeric, format: .binary, context: .default)
            #expect(value == result)
        }
    }

    @Test(arguments: [
        (250, 1, 0),        // 1e1000
        (-250, 1, 1000),    // 1e-1000
        (.max, 1, 0),       // Maximum weight, with trailing zero groups omitted.
        (.max, 32768, 0),   // Maximum weight, with all integer groups present.
    ] as [(Int16, UInt16, Int16)])
    func decodeOutOfRangeBinaryNumeric(weight: Int16, digitCount: UInt16, scale: Int16) {
        var buffer = ByteBuffer()
        buffer.writeInteger(digitCount)
        buffer.writeInteger(weight)
        buffer.writeInteger(Int16(0)) // positive
        buffer.writeInteger(scale)
        for _ in 0..<digitCount {
            buffer.writeInteger(Int16(1))
        }

        #expect(throws: PostgresDecodingError.Code.failure) {
            try Decimal(from: &buffer, type: .numeric, format: .binary, context: .default)
        }
    }

    @Test func decodeFailureInvalidType() {
        var buffer = ByteBuffer()
        buffer.writeInteger(Int64(0))

        #expect(throws: PostgresDecodingError.Code.typeMismatch) {
            try Decimal(from: &buffer, type: .int8, format: .binary, context: .default)
        }
    }

}
