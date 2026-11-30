// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;
using ReactiveUI.Primitives.Core;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Checks timestamp and interval value equality, including null payloads.</summary>
public partial class MomentTests
{
    /// <summary>A narrow range gives both equal and unequal values and timestamps.</summary>
    private const int InputLimit = 5;

    /// <summary>Generates a nullable payload and a timestamp offset.</summary>
    private static readonly Gen<(string? Value, long Ticks)> TimestampedValues = Gen.Select(
        Gen.OneOf(Gen.Const((string?)null), Gen.Int[0, InputLimit].Select(static value => (string?)$"value:{value}")),
        Gen.Long[0, InputLimit]);

    /// <summary>Equality and hash codes follow the value and time tuple, independently of nullness.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task TimestampAndIntervalEqualityFollowTheirFields() =>
        await Assert.That(static () => Gen.Select(TimestampedValues, TimestampedValues).Sample(static (left, right) =>
        {
            Moment<string?> firstMoment = new(left.Value, DateTimeOffset.UnixEpoch.AddTicks(left.Ticks));
            Moment<string?> secondMoment = new(right.Value, DateTimeOffset.UnixEpoch.AddTicks(right.Ticks));
            TimeInterval<string?> firstInterval = new(left.Value, TimeSpan.FromTicks(left.Ticks));
            TimeInterval<string?> secondInterval = new(right.Value, TimeSpan.FromTicks(right.Ticks));
            var equal = left == right;

            return (firstMoment == secondMoment) == equal && (firstInterval == secondInterval) == equal
                && firstMoment.Equals((object)secondMoment) == equal && firstInterval.Equals((object)secondInterval) == equal
                && (!equal || (firstMoment.GetHashCode() == secondMoment.GetHashCode() && firstInterval.GetHashCode() == secondInterval.GetHashCode()))
                && (left.Value is null || (firstMoment.ToString().Contains(left.Value, StringComparison.Ordinal)
                    && firstInterval.ToString().Contains(left.Value, StringComparison.Ordinal)));
        })).ThrowsNothing();
}
