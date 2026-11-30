// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using CsCheck;
using ReactiveUI.Primitives.Async.Disposables;

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>Checks asynchronous collection membership and ownership.</summary>
public class MultipleDisposableAsyncTests
{
    /// <summary>The most disposables in a generated registration script.</summary>
    private const int ScriptLimit = 24;

    /// <summary>Removal, clear and disposal release each owned resource once, including additions after disposal.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Task MembershipAndDisposalFollowTheModel() =>
        Gen.Bool.Array[0, ScriptLimit].SampleAsync(static async removed =>
        {
            var collection = new MultipleDisposableAsync();
            StrongBox<int> calls = new();
            List<IAsyncDisposable> retained = [];
            try
            {
                foreach (var remove in removed)
                {
                    var item = DisposableAsync.Create(calls, CountDispose);
                    await collection.AddAsync(item);
                    await Assert.That(collection.Contains(item)).IsTrue();
                    if (remove)
                    {
                        await Assert.That(await collection.Remove(item)).IsTrue();
                        await Assert.That(collection.Contains(item)).IsFalse();
                    }
                    else
                    {
                        retained.Add(item);
                    }
                }

                await Assert.That(collection.Count).IsEqualTo(retained.Count);
                await Assert.That(calls.Value).IsEqualTo(removed.Count(static value => value));
                await collection.Clear();
                await Assert.That(collection.Count).IsEqualTo(0);
                await Assert.That(calls.Value).IsEqualTo(removed.Length);
            }
            finally
            {
                await collection.DisposeAsync();
            }

            await collection.AddAsync(DisposableAsync.Create(calls, CountDispose));
            await Assert.That(calls.Value).IsEqualTo(removed.Length + 1);
        });

    /// <summary>Counts the release of a resource.</summary>
    /// <param name="calls">The disposal counter.</param>
    /// <returns>A completed disposal task.</returns>
    private static ValueTask CountDispose(StrongBox<int> calls)
    {
        calls.Value++;
        return default;
    }
}
