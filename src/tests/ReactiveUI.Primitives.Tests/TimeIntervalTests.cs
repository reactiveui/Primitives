// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using ReactiveUI.Primitives.Core;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Verifies <see cref="TimeInterval{T}"/> equality and hashing contracts.</summary>
public partial class TimeIntervalTests
{
    /// <summary>A fixed non-zero interval shared by the time-interval tests.</summary>
    private static readonly TimeSpan SampleInterval = TimeSpan.FromMilliseconds(123);

    /// <summary>Verifies a time interval with a null value uses a deterministic null hash code.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task NullValueTimeIntervalUsesDeterministicNullHashCode()
    {
        const int NullHashSeed = 1963;
        TimeInterval<string?> timeInterval = new(null, SampleInterval);
        await Assert.That(timeInterval.GetHashCode()).IsEqualTo(SampleInterval.GetHashCode() ^ NullHashSeed);
    }
}
