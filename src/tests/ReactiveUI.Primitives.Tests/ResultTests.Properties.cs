// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Property-based checks for <see cref="Result"/>.</summary>
public partial class ResultTests
{
    /// <summary>A failure keeps its exception and message, and exactly one of success or failure holds.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task Failure_WhenGivenAnyMessage_ThenCarriesTheExceptionAndReportsFailure() =>
        await Assert.That(static () => Gen.String.Sample(static message =>
        {
            InvalidOperationException error = new(message);
            var result = Result.Failure(error);

            return result.IsFailure
                && !result.IsSuccess
                && ReferenceEquals(result.Exception, error)
                && result.ToString() == $"Failure{{{error.Message}}}"
                && new Result(error) == result;
        })).ThrowsNothing();

    /// <summary>Rethrowing a failure throws the same exception instance, and a success never throws.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task TryThrow_WhenGivenAnyMessage_ThenRethrowsTheSameExceptionOnlyForFailure() =>
        await Assert.That(static () => Gen.String.Sample(static message =>
        {
            InvalidOperationException error = new(message);
            var failure = Result.Failure(error);
            var thrown = Assert.Throws<InvalidOperationException>(failure.TryThrow);

            Result.Success.TryThrow();
            return ReferenceEquals(thrown, error);
        })).ThrowsNothing();
}
