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
