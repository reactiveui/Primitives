// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Text.RegularExpressions;
using CsCheck;

namespace ReactiveUI.Primitives.Extensions.Tests.Operators;

/// <summary>Checks regex filtering for arbitrary input strings and invalid patterns.</summary>
public partial class FilterRegexObservableTests
{
    /// <summary>The largest generated batch of strings.</summary>
    private const int BatchLimit = 24;

    /// <summary>Generates patterns with matches on different parts of the input.</summary>
    private static readonly Gen<string> Patterns = Gen.OneOf(Gen.Const("^a"), Gen.Const("[0-9]"), Gen.Const("^$"), Gen.Const("\\s"));

    /// <summary>The operator forwards exactly the non-null inputs that match the pattern.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task FilterMatchesRegex() =>
        await Assert.That(static () => Gen.Select(Gen.String.Array[0, BatchLimit], Patterns)
            .Sample(static (values, pattern) =>
            {
                string[] inputs = [null!, string.Empty, "a", "0", " ", .. values];
                List<string> actual = [];
                var completed = 0;
                using var subscription = inputs.FromArray().Filter(pattern).Subscribe(actual.Add, () => completed++);

                return completed == 1 && actual.SequenceEqual(
                    inputs.Where(value => value is not null && Matches(value, pattern)));
            })).ThrowsNothing();

    /// <summary>An unclosed group is rejected before any subscription starts.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task FilterRejectsInvalidPatternsAtConstruction() =>
        await Assert.That(static () => Gen.String.Sample(static suffix =>
        {
            var pattern = $"({Regex.Escape(suffix)}";
            return Assert.Throws<RegexParseException>(() => Array.Empty<string>().FromArray().Filter(pattern)) is not null;
        })).ThrowsNothing();

    /// <summary>Evaluates the fixed patterns independently of the filter operator.</summary>
    /// <param name="value">The input string.</param>
    /// <param name="pattern">The selected pattern.</param>
    /// <returns>Whether the input matches the selected pattern.</returns>
    private static bool Matches(string value, string pattern) =>
        pattern switch
        {
            "^a" => value.StartsWith('a'),
            "[0-9]" => value.Any(char.IsAsciiDigit),
            "^$" => value is "" or "\n",
            _ => value.Any(char.IsWhiteSpace),
        };
}
