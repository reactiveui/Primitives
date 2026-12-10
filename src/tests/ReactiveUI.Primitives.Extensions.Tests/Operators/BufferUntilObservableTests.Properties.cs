// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;

namespace ReactiveUI.Primitives.Extensions.Tests.Operators;

/// <summary>Checks delimiter framing against substring search.</summary>
public class BufferUntilObservableTests
{
    /// <summary>The largest generated input stream.</summary>
    private const int InputLimit = 64;

    /// <summary>The largest generated frame-length limit, kept small so overflows are common.</summary>
    private const int MaxGeneratedLimit = 8;

    /// <summary>Generates a small alphabet so every delimiter occurs often.</summary>
    private static readonly Gen<char> Characters = Gen.OneOf(Gen.Const('<'), Gen.Const('>'), Gen.Const('a'), Gen.Const('\0'));

    /// <summary>Frames are disjoint and ordered, including when the delimiters are identical.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task BufferUntilMatchesSubstringSearch() =>
        await Assert.That(static () => Gen.Select(Characters.Array[0, InputLimit], Characters, Characters)
            .Sample(static (characters, start, end) =>
            {
                List<string> actual = [];
                var completed = 0;
                using var subscription = characters.FromArray().BufferUntil(start, end)
                    .Subscribe(actual.Add, () => completed++);

                return completed == 1 && actual.SequenceEqual(FindFrames(new(characters), start, end));
            })).ThrowsNothing();

    /// <summary>
    /// A frame longer than the limit fails the sequence with <see cref="InvalidOperationException"/>; the frames before
    /// it are still delivered, and nothing follows the error.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task BufferUntilStopsAtTheFirstFrameLongerThanTheLimit() =>
        await Assert.That(static () => Gen.Select(Characters.Array[0, InputLimit], Characters, Characters, Gen.Int[1, MaxGeneratedLimit])
            .Sample(static (characters, start, end, limit) =>
            {
                List<string> actual = [];
                Exception? error = null;
                var completed = 0;
                using var subscription = characters.FromArray().BufferUntil(start, end, limit)
                    .Subscribe(actual.Add, e => error = e, () => completed++);

                var frames = FindFrames(new(characters), start, end).ToList();
                var overflows = frames.Exists(frame => frame.Length > limit);
                var expected = frames.TakeWhile(frame => frame.Length <= limit);

                return actual.SequenceEqual(expected)
                    && (overflows ? error is InvalidOperationException && completed == 0 : error is null && completed == 1);
            })).ThrowsNothing();

    /// <summary>Values and terminals a source sends after the sequence has stopped are ignored.</summary>
    /// <param name="stopWithError">Whether the first terminal is an error rather than completion.</param>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task BufferUntilIgnoresNotificationsAfterItStops(bool stopWithError)
    {
        SyncDirectSource<char> source = new();
        List<string> frames = [];
        var errors = 0;
        var completions = 0;
        using var subscription = source.BufferUntil('<', '>').Subscribe(frames.Add, _ => errors++, () => completions++);

        if (stopWithError)
        {
            source.Observer.OnError(new InvalidOperationException("stop"));
        }
        else
        {
            source.Observer.OnCompleted();
        }

        // The source ignores the Rx contract and keeps calling; none of this may reach downstream.
        source.Observer.OnNext('<');
        source.Observer.OnNext('>');
        source.Observer.OnError(new InvalidOperationException("late"));
        source.Observer.OnCompleted();

        await Assert.That(frames).IsEmpty();
        await Assert.That(errors + completions).IsEqualTo(1);
        await Assert.That(source.DisposeCount).IsEqualTo(1);
    }

    /// <summary>Finds complete frames and any final unfinished frame.</summary>
    /// <param name="input">The whole input stream.</param>
    /// <param name="start">The opening delimiter.</param>
    /// <param name="end">The closing delimiter.</param>
    /// <returns>The frames in source order.</returns>
    private static IEnumerable<string> FindFrames(string input, char start, char end)
    {
        var offset = 0;
        while (offset < input.Length)
        {
            var first = input.IndexOf(start, offset);
            if (first < 0)
            {
                yield break;
            }

            var last = input.IndexOf(end, first);
            offset = last < 0 ? input.Length : last + 1;
            yield return input[first..offset];
        }
    }
}
