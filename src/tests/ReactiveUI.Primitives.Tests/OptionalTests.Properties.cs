// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Property-based checks for <see cref="Optional{T}"/> and <see cref="Optional"/>.</summary>
public partial class OptionalTests
{
    /// <summary>Generates strings that are null about a fifth of the time.</summary>
    private static readonly Gen<string?> NullableStrings = Gen.String.Null();

    /// <summary>Creating an optional from any string keeps the value, and treats null as absent.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task Create_WhenGivenAnyString_ThenHasValueOnlyForNonNullAndKeepsTheValue() =>
        await Assert.That(static () => NullableStrings.Sample(static value =>
        {
            var optional = Optional<string?>.Create(value);
            Optional<string?> constructed = new(value);
            Optional<string?> implicitOptional = value;

            return optional.HasValue == (value is not null)
                && constructed == optional
                && implicitOptional == optional
                && Optional<string?>.Some(value) == optional
                && Optional.Some(value) == optional
                && Optional<string?>.ToOptional(value) == optional
                && (value is null || (optional.Value == value
                    && Optional<string?>.FromOptional(optional) == value
                    && (string?)optional == value));
        })).ThrowsNothing();

    /// <summary>Reading the value of an empty optional always throws.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task Value_WhenTheOptionalIsEmpty_ThenAlwaysThrows() =>
        await Assert.That(static () => Gen.Int.Sample(static sample =>
            Optional<int>.Create(sample).Value == sample
            && Assert.Throws<InvalidOperationException>(static () => _ = Optional<int>.None.Value) is not null
            && Assert.Throws<InvalidOperationException>(static () => _ = (int)Optional<int>.Empty) is not null)).ThrowsNothing();

    /// <summary>Two optionals are equal exactly when the wrapped strings are equal, and equal optionals share a hash code.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task Equals_WhenComparingTwoOptionals_ThenMatchesTheEqualityOfTheValues() =>
        await Assert.That(static () => Gen.Select(NullableStrings, NullableStrings).Sample(static (left, right) =>
        {
            var leftOptional = Optional<string?>.Create(left);
            var rightOptional = Optional<string?>.Create(right);
            var valuesMatch = string.Equals(left, right, StringComparison.Ordinal);

            return leftOptional.Equals(rightOptional) == valuesMatch
                && (leftOptional == rightOptional) == valuesMatch
                && (!valuesMatch || leftOptional.GetHashCode() == rightOptional.GetHashCode());
        })).ThrowsNothing();

    /// <summary>TryGetValue reports presence and hands back the wrapped value.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task TryGetValue_WhenGivenAnyString_ThenMirrorsPresenceAndValue() =>
        await Assert.That(static () => NullableStrings.Sample(static value =>
        {
            var found = Optional.TryGetValue(Optional<string?>.Create(value), out var result);

            return found == (value is not null) && result == value;
        })).ThrowsNothing();

    /// <summary>ToString shows the value when present and the none marker otherwise.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task ToString_WhenGivenAnyString_ThenShowsTheValueOrTheNoneMarker() =>
        await Assert.That(static () => NullableStrings.Sample(static value =>
            Optional<string?>.Create(value).ToString() == (value ?? "<None>"))).ThrowsNothing();
}
