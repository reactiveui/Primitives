// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using ReactiveUI.Primitives.Concurrency;

namespace ReactiveUI.Primitives.Tests;

/// <summary>
/// The overloads of one windowing operator, <c>Slice</c> or its Rx-named twin <c>Window</c>, so one set of argument
/// checks runs against both.
/// </summary>
/// <param name="ByCount">Windows of a fixed count.</param>
/// <param name="ByCountAndSkip">Windows of a fixed count, started every few values.</param>
/// <param name="BySpan">Windows of a fixed time span.</param>
/// <param name="BySpanOn">Windows of a fixed time span on a given sequencer.</param>
/// <param name="BySpanAndShift">Windows of a fixed time span, started at a fixed shift.</param>
/// <param name="BySpanAndShiftOn">Windows of a fixed time span and shift on a given sequencer.</param>
/// <param name="BySpanOrCount">Windows that close at a time span or a count.</param>
/// <param name="BySpanOrCountOn">Windows that close at a time span or a count, on a given sequencer.</param>
/// <param name="ByBoundaries">Windows that close at each boundary value.</param>
/// <param name="ByClosing">Windows that close when a selected sequence fires.</param>
/// <param name="ByOpeningAndClosing">Windows opened by one sequence and closed by a selected one.</param>
internal readonly record struct WindowingOverloads(
    Func<IObservable<string>, int, IObservable<IObservable<string>>> ByCount,
    Func<IObservable<string>, int, int, IObservable<IObservable<string>>> ByCountAndSkip,
    Func<IObservable<string>, TimeSpan, IObservable<IObservable<string>>> BySpan,
    Func<IObservable<string>, TimeSpan, ISequencer, IObservable<IObservable<string>>> BySpanOn,
    Func<IObservable<string>, TimeSpan, TimeSpan, IObservable<IObservable<string>>> BySpanAndShift,
    Func<IObservable<string>, TimeSpan, TimeSpan, ISequencer, IObservable<IObservable<string>>> BySpanAndShiftOn,
    Func<IObservable<string>, TimeSpan, int, IObservable<IObservable<string>>> BySpanOrCount,
    Func<IObservable<string>, TimeSpan, int, ISequencer, IObservable<IObservable<string>>> BySpanOrCountOn,
    Func<IObservable<string>, IObservable<string>, IObservable<IObservable<string>>> ByBoundaries,
    Func<IObservable<string>, Func<IObservable<string>>, IObservable<IObservable<string>>> ByClosing,
    Func<IObservable<string>, IObservable<string>, Func<string, IObservable<string>>, IObservable<IObservable<string>>> ByOpeningAndClosing);
