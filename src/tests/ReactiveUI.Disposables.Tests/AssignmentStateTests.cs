// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;
using ReactiveUI.Primitives.Disposables;

namespace ReactiveUI.Disposables.Tests;

/// <summary>Tests the single-assignment slot that a type keeps as a field.</summary>
public class AssignmentStateTests
{
    /// <summary>The most operations one generated script runs.</summary>
    private const int MaxOperations = 12;

    /// <summary>Disposing the slot runs the action and disposes the assigned value, once each.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task DisposeRunsTheActionAndDisposesTheValueOnce()
    {
        var actions = 0;
        CountingDisposable value = new();
        AssignmentState state = new(() => actions++);
        state.Assign(value);

        state.Dispose();
        state.Dispose();

        await Assert.That(state.IsDisposed).IsTrue();
        await Assert.That(actions).IsEqualTo(1);
        await Assert.That(value.DisposeCount).IsEqualTo(1);
    }

    /// <summary>A second assignment throws and leaves the first value in place.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task SecondAssignThrows()
    {
        CountingDisposable first = new();
        AssignmentState state = default;
        state.Assign(first);

        var error = Assert.Throws<InvalidOperationException>(() => state.Assign(new CountingDisposable()));

        await Assert.That(error).IsNotNull();
        state.Dispose();
        await Assert.That(first.DisposeCount).IsEqualTo(1);
    }

    /// <summary>A value assigned after disposal is disposed straight away.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task AssignAfterDisposeDisposesTheValue()
    {
        CountingDisposable late = new();
        AssignmentState state = default;
        state.Dispose();

        state.Assign(late);

        await Assert.That(late.DisposeCount).IsEqualTo(1);
    }

    /// <summary>Assigning <see langword="null"/> throws.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task AssignNullThrows()
    {
        AssignmentState state = default;

        var error = Assert.Throws<ArgumentNullException>(() => state.Assign(null!));

        await Assert.That(error.ParamName).IsEqualTo("disposable");
    }

    /// <summary>
    /// For any order of assignments and disposals, the first value assigned is disposed exactly once if the slot is
    /// ever disposed, every later value assigned before disposal throws and stays undisposed, and every value assigned
    /// after disposal is disposed straight away.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task AnyScriptKeepsTheSingleAssignmentRules() =>
        await Assert.That(static () => Gen.Bool.Array[0, MaxOperations].Sample(static script =>
        {
            AssignmentState state = default;
            List<(CountingDisposable Value, bool Threw, bool AfterDispose)> assigned = [];
            var disposed = false;
            foreach (var assign in script)
            {
                if (!assign)
                {
                    state.Dispose();
                    disposed = true;
                    continue;
                }

                CountingDisposable value = new();
                var threw = false;
                try
                {
                    state.Assign(value);
                }
                catch (InvalidOperationException)
                {
                    threw = true;
                }

                assigned.Add((value, threw, disposed));
            }

            var firstAccepted = assigned.FindIndex(static entry => !entry.Threw && !entry.AfterDispose);
            for (var index = 0; index < assigned.Count; index++)
            {
                var (value, threw, afterDispose) = assigned[index];
                var expected = afterDispose || (index == firstAccepted && disposed) ? 1 : 0;
                if (value.DisposeCount != expected || threw == (afterDispose || index == firstAccepted))
                {
                    return false;
                }
            }

            return state.IsDisposed == disposed;
        })).ThrowsNothing();
}
