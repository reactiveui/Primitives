// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using ReactiveUI.Primitives;
using ReactiveUI.Primitives.Advanced;
using ReactiveUI.Primitives.ArityOperators.Generation;
using ReactiveUI.Primitives.Async;

// Every overload of these methods that takes two or more sources becomes an ArityOperatorTable entry.
// A new arity added to the library joins the tests on the next build, with no test changes.
[assembly: ArityOperatorSource(typeof(LinqExtensions), nameof(LinqExtensions.CombineLatest), nameof(LinqExtensions.SyncLatest))]
[assembly: ArityOperatorSource(
    typeof(CombineLatestSignal),
    nameof(CombineLatestSignal.Create),
    nameof(CombineLatestSignal.CreateTuple),
    TupleProjection = typeof(LinqExtensions))]
[assembly: ArityOperatorSource(typeof(CombineLatestSignal<>), nameof(CombineLatestSignal<>.Create))]
[assembly: ArityOperatorSource(
    typeof(SignalAsyncExtensions),
    nameof(SignalAsyncExtensions.CombineLatest),
    nameof(SignalAsyncExtensions.SyncLatest))]
