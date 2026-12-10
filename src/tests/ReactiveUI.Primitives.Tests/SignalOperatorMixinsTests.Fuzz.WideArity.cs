// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using ReactiveUI.Primitives.ArityOperators;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Fuzz table entries for the operators that combine many sources.</summary>
public partial class SignalOperatorMixinsTests
{
    /// <summary>
    /// Lists every arity-based overload from the generated table. The fuzz sources alternate across the overload's
    /// parameters, so the first and second fuzz source each feed several positions.
    /// </summary>
    /// <returns>The named operators.</returns>
    private static IEnumerable<FuzzOperator> ArityFuzzOperators()
    {
        foreach (var entry in ArityOperatorTable.Observable)
        {
            yield return new(entry.Name, (a, b, _) =>
            {
                var sources = new IObservable<int>[entry.Arity];
                for (var index = 0; index < sources.Length; index++)
                {
                    sources[index] = int.IsEvenInteger(index) ? a : b;
                }

                return entry.Combine(sources);
            });
        }
    }
}
