// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Globalization;
using System.Text;
using CsCheck;
using ReactiveUI.Primitives.ObservableEvents.CodeGeneration;

namespace ReactiveUI.Primitives.ObservableEvents.Tests;

/// <summary>Checks mixed append operations against a standard string builder.</summary>
public sealed partial class PooledStringBuilderTests
{
    /// <summary>Maximum size of the generated append script.</summary>
    private const int ScriptLimit = 32;

    /// <summary>Maximum width for generated indentation.</summary>
    private const int IndentLimit = 24;

    /// <summary>Generates arguments for each append kind, including strings long enough to trigger growth.</summary>
    private static readonly Gen<(AppendKind Kind, string Value, int Number, int Indent, char Character)> Appends =
        Gen.Select(Gen.Int[0, (int)AppendKind.Fragment].Select(static kind => (AppendKind)kind), Gen.String, Gen.Int[0, int.MaxValue], Gen.Int[0, IndentLimit], Gen.Char);

    /// <summary>The append overloads sampled by the script.</summary>
    private enum AppendKind
    {
        /// <summary>Appends text.</summary>
        Text = 0,

        /// <summary>Appends one character.</summary>
        Character = 1,

        /// <summary>Appends a decimal integer.</summary>
        Number = 2,

        /// <summary>Appends text followed by a newline.</summary>
        Line = 3,

        /// <summary>Appends leading spaces.</summary>
        Indent = 4,

        /// <summary>Indents each nonempty line of a block.</summary>
        Block = 5,

        /// <summary>Drains another builder into this one.</summary>
        Fragment = 6,
    }

    /// <summary>Mixed appends preserve exact content and length through buffer growth and reuse.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task AppendScriptMatchesStringBuilder() =>
        await Assert.That(static () => Appends.Array[1, ScriptLimit].Sample(static appends =>
        {
            var actual = new PooledStringBuilder();
            StringBuilder expected = new();
            foreach (var (kind, value, number, indent, character) in appends)
            {
                AppendToBoth(actual, expected, kind, value, number, indent, character);
                if (actual.Length == expected.Length)
                {
                    continue;
                }

                actual.Return();
                return false;
            }

            return actual.ToStringAndReturn() == expected.ToString() && actual.Length == 0;
        })).ThrowsNothing();

    /// <summary>Applies one command to the pooled builder and to the model.</summary>
    /// <param name="actual">The pooled builder.</param>
    /// <param name="expected">The independent builder model.</param>
    /// <param name="kind">The append overload to exercise.</param>
    /// <param name="value">Text for a string append.</param>
    /// <param name="number">The non-negative value for a decimal append.</param>
    /// <param name="indent">The width for an indentation append.</param>
    /// <param name="character">The value for a character append.</param>
    private static void AppendToBoth(PooledStringBuilder actual, StringBuilder expected, AppendKind kind, string value, int number, int indent, char character)
    {
        switch (kind)
        {
            case AppendKind.Text:
            {
                _ = actual.Append(value);
                _ = expected.Append(value);
                break;
            }

            case AppendKind.Character:
            {
                _ = actual.Append(character);
                _ = expected.Append(character);
                break;
            }

            case AppendKind.Number:
            {
                _ = actual.Append(number);
                _ = expected.Append(number.ToString(CultureInfo.InvariantCulture));
                break;
            }

            case AppendKind.Line:
            {
                _ = actual.AppendLine(value);
                _ = expected.Append(value).Append('\n');
                break;
            }

            case AppendKind.Indent:
            {
                _ = actual.AppendIndent(indent);
                _ = expected.Append(' ', indent);
                break;
            }

            case AppendKind.Block:
            {
                var block = $"\n{value}\n\n{character}x";
                _ = actual.AppendIndentedLines(block, indent);
                foreach (var line in block.Split('\n'))
                {
                    _ = expected.Append(' ', line.Length == 0 ? 0 : indent).Append(line).Append('\n');
                }

                break;
            }

            default:
            {
                var fragment = new PooledStringBuilder().Append(value);
                _ = actual.Append(fragment);
                _ = expected.Append(value);
                break;
            }
        }
    }
}
