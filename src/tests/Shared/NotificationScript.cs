// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;

namespace ReactiveUI.Primitives.Tests.Shared;

/// <summary>A generated run of values followed by an optional terminal notification.</summary>
/// <param name="Values">The values to send, in order.</param>
/// <param name="Ending">How the run ends.</param>
internal readonly record struct NotificationScript(int[] Values, ScriptEnding Ending)
{
    /// <summary>The most values a generated script sends.</summary>
    private const int MaxValues = 12;

    /// <summary>The largest generated value.</summary>
    private const int MaxValue = 20;

    /// <summary>Gets a generator of small scripts with every kind of ending.</summary>
    public static Gen<NotificationScript> Gen { get; } =
        CsCheck.Gen.Select(
            CsCheck.Gen.Int[-MaxValue, MaxValue].Array[0, MaxValues],
            CsCheck.Gen.Enum<ScriptEnding>(),
            static (values, ending) => new NotificationScript(values, ending));

    /// <summary>Sends the script to <paramref name="observer"/>.</summary>
    /// <param name="observer">The observer, usually a subject feeding the operator under test.</param>
    /// <param name="error">The error sent when the script ends with one.</param>
    internal void SendTo(IObserver<int> observer, Exception error)
    {
        foreach (var value in Values)
        {
            observer.OnNext(value);
        }

        if (Ending == ScriptEnding.Completed)
        {
            observer.OnCompleted();
            return;
        }

        if (Ending == ScriptEnding.Error)
        {
            observer.OnError(error);
        }
    }
}
