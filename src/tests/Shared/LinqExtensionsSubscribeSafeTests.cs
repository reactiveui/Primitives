// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Reactive;
using System.Reactive.Linq;
using ReactiveUI.Primitives.Advanced;
#if REACTIVE_TESTS
using ReactiveUI.Primitives.Reactive;
#endif

namespace ReactiveUI.Primitives.Tests.Shared;

/// <summary>
/// Checks every static <c>SubscribeSafe</c> and <c>SubscribeSafeErrors</c> overload with System.Reactive imported.
/// Each test project compiles this file against its own <c>LinqExtensions</c> and <c>Signal</c>, through the
/// <c>SubscribeSafeExtensions</c> and <c>SubscribeSafeSignal</c> aliases in its project file.
/// </summary>
public class LinqExtensionsSubscribeSafeTests
{
    /// <summary>The first non-null test value.</summary>
    private const int One = 1;

    /// <summary>The second non-null test value.</summary>
    private const int Two = 2;

    /// <summary>The string value used by the nullable object tests.</summary>
    private const string SubscribeSafeValue = "value";

    /// <summary>Verifies fluent <c>SubscribeSafe</c> accepts nullable object values with Rx imports present.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task SubscribeSafeFluentAcceptsNullableObjectHandlerWithRxImports()
    {
        var source = Observable.Concat(
            Observable.Return<object?>(null),
            Observable.Return<object?>(SubscribeSafeValue));
        List<object?> values = [];
        Exception? observed = null;

        void OnNext(object? value) => values.Add(value);

        using var subscription = source.SubscribeSafe(OnNext, error => observed = error);

        await Assert.That(values.SequenceEqual((object?[])[null, SubscribeSafeValue])).IsTrue();
        await Assert.That(observed).IsNull();
    }

    /// <summary>Verifies fluent <c>SubscribeSafe</c> accepts nullable value types with Rx imports present.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task SubscribeSafeFluentAcceptsNullableValueTypeHandlerWithRxImports()
    {
        var source = SubscribeSafeSignal.FromEnumerable<int?>([null, One, null, Two]);
        List<int?> values = [];
        Exception? observed = null;

        void OnNext(int? value) => values.Add(value);

        using var subscription = source.SubscribeSafe(OnNext, error => observed = error);

        await Assert.That(values.SequenceEqual((int?[])[null, One, null, Two])).IsTrue();
        await Assert.That(observed).IsNull();
    }

    /// <summary>Verifies <c>SubscribeSafe</c> accepts a handler for nullable object values.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task SubscribeSafeAcceptsNullableObjectHandler()
    {
        var source = SubscribeSafeSignal.FromEnumerable<object?>([null, SubscribeSafeValue]);
        List<object?> values = [];
        Exception? observed = null;

        void OnNext(object? value) => values.Add(value);

        using var subscription = SubscribeSafeExtensions.SubscribeSafe(source, OnNext, error => observed = error);

        await Assert.That(values.SequenceEqual((object?[])[null, SubscribeSafeValue])).IsTrue();
        await Assert.That(observed).IsNull();
    }

    /// <summary>Verifies <c>SubscribeSafe</c> keeps a handler for non-nullable reference values.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task SubscribeSafeAcceptsNonNullableObjectHandler()
    {
        var source = SubscribeSafeSignal.FromEnumerable([SubscribeSafeValue]);
        List<string> values = [];
        Exception? observed = null;

        void OnNext(string value) => values.Add(value);

        using var subscription = SubscribeSafeExtensions.SubscribeSafe(source, OnNext, error => observed = error);

        await Assert.That(values.SequenceEqual([SubscribeSafeValue])).IsTrue();
        await Assert.That(observed).IsNull();
    }

    /// <summary>Verifies every non-nullable value-type overload of <c>SubscribeSafe</c> and <c>SubscribeSafeErrors</c>.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task SubscribeSafeAcceptsNonNullableValueTypeOverloads()
    {
        var source = Observable.Return(Unit.Default);
        List<Unit> values = [];
        Exception? observed = null;
        var completed = 0;

        void OnError(Exception error) => observed = error;

        using var callbackSubscription = SubscribeSafeExtensions.SubscribeSafe(source, values.Add, OnError, (byte)0);
        using var completionSubscription = SubscribeSafeExtensions.SubscribeSafe(
            source,
            values.Add,
            OnError,
            () => completed++,
            (byte)0);
        using var observerSubscription = SubscribeSafeExtensions.SubscribeSafe(
            source,
            Observer.Create<Unit>(values.Add, OnError),
            (byte)0);

        InvalidOperationException expected = new("expected");
        using var errorSubscription = SubscribeSafeExtensions.SubscribeSafeErrors(
            Observable.Throw<Unit>(expected),
            OnError,
            (byte)0);
        using var terminalSubscription = SubscribeSafeExtensions.SubscribeSafeErrors(
            source,
            OnError,
            () => completed++,
            (byte)0);

        await Assert.That(values.SequenceEqual([Unit.Default, Unit.Default, Unit.Default])).IsTrue();
        await Assert.That(observed).IsSameReferenceAs(expected);
        await Assert.That(completed).IsEqualTo(Two);
    }

    /// <summary>Verifies <c>SubscribeSafe</c> accepts a handler for nullable value types.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task SubscribeSafeAcceptsNullableValueTypeHandler()
    {
        var source = SubscribeSafeSignal.FromEnumerable<int?>([null, One, null, Two]);
        List<int?> values = [];
        Exception? observed = null;

        void OnNext(int? value) => values.Add(value);

        using var subscription = SubscribeSafeExtensions.SubscribeSafe(source, OnNext, error => observed = error);

        await Assert.That(values.SequenceEqual((int?[])[null, One, null, Two])).IsTrue();
        await Assert.That(observed).IsNull();
    }

    /// <summary>Verifies the observer overloads of <c>SubscribeSafe</c> for nullable reference and value types.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task SubscribeSafeAcceptsNullableObserverOverloads()
    {
        var referenceSource = SubscribeSafeSignal.FromEnumerable<object?>([null, SubscribeSafeValue]);
        List<object?> referenceValues = [];
        var referenceObserver = Witness.Create<object?>(referenceValues.Add, static _ => { });

        using var referenceSubscription = SubscribeSafeExtensions.SubscribeSafe(referenceSource, referenceObserver);

        var valueSource = SubscribeSafeSignal.FromEnumerable<int?>([null, One, null, Two]);
        List<int?> valueValues = [];
        var valueObserver = Witness.Create<int?>(valueValues.Add, static _ => { });

        using var valueSubscription = SubscribeSafeExtensions.SubscribeSafe(valueSource, valueObserver);

        await Assert.That(referenceValues.SequenceEqual((object?[])[null, SubscribeSafeValue])).IsTrue();
        await Assert.That(valueValues.SequenceEqual((int?[])[null, One, null, Two])).IsTrue();
    }

    /// <summary>Verifies the completion-callback overloads of <c>SubscribeSafe</c> for nullable reference and value types.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task SubscribeSafeAcceptsNullableCompletionCallbackOverloads()
    {
        var referenceSource = SubscribeSafeSignal.FromEnumerable<object?>([null, SubscribeSafeValue]);
        List<object?> referenceValues = [];
        Exception? referenceObserved = null;
        var referenceCompleted = 0;

        void OnReferenceNext(object? value) => referenceValues.Add(value);

        using var referenceSubscription = SubscribeSafeExtensions.SubscribeSafe(
            referenceSource,
            OnReferenceNext,
            error => referenceObserved = error,
            () => referenceCompleted++);

        var valueSource = SubscribeSafeSignal.FromEnumerable<int?>([null, One, null, Two]);
        List<int?> valueValues = [];
        Exception? valueObserved = null;
        var valueCompleted = 0;

        void OnValueNext(int? value) => valueValues.Add(value);

        using var valueSubscription = SubscribeSafeExtensions.SubscribeSafe(
            valueSource,
            OnValueNext,
            error => valueObserved = error,
            () => valueCompleted++);

        await Assert.That(referenceValues.SequenceEqual((object?[])[null, SubscribeSafeValue])).IsTrue();
        await Assert.That(referenceObserved).IsNull();
        await Assert.That(referenceCompleted).IsEqualTo(1);
        await Assert.That(valueValues.SequenceEqual((int?[])[null, One, null, Two])).IsTrue();
        await Assert.That(valueObserved).IsNull();
        await Assert.That(valueCompleted).IsEqualTo(1);
    }

    /// <summary>Verifies the error-only overloads of <c>SubscribeSafeErrors</c> for nullable reference and value types.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task SubscribeSafeErrorsAcceptsNullableErrorOnlyOverloads()
    {
        InvalidOperationException referenceError = new("reference");
        InvalidOperationException valueError = new("value");
        Exception? observedReferenceError = null;
        Exception? observedValueError = null;

        using var referenceSubscription = SubscribeSafeExtensions.SubscribeSafeErrors(
            SubscribeSafeSignal.Fail<object?>(referenceError),
            error => observedReferenceError = error);
        using var valueSubscription = SubscribeSafeExtensions.SubscribeSafeErrors(
            SubscribeSafeSignal.Fail<int?>(valueError),
            error => observedValueError = error);

        await Assert.That(observedReferenceError).IsSameReferenceAs(referenceError);
        await Assert.That(observedValueError).IsSameReferenceAs(valueError);
    }

    /// <summary>Verifies the terminal-completion overloads of <c>SubscribeSafeErrors</c> for nullable reference and value types.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task SubscribeSafeErrorsAcceptsNullableTerminalCompletionOverloads()
    {
        Exception? referenceObserved = null;
        Exception? valueObserved = null;
        var referenceCompleted = 0;
        var valueCompleted = 0;

        using var referenceSubscription = SubscribeSafeExtensions.SubscribeSafeErrors(
            SubscribeSafeSignal.FromEnumerable<object?>([null, SubscribeSafeValue]),
            error => referenceObserved = error,
            () => referenceCompleted++);
        using var valueSubscription = SubscribeSafeExtensions.SubscribeSafeErrors(
            SubscribeSafeSignal.FromEnumerable<int?>([null, One, null, Two]),
            error => valueObserved = error,
            () => valueCompleted++);

        await Assert.That(referenceObserved).IsNull();
        await Assert.That(referenceCompleted).IsEqualTo(1);
        await Assert.That(valueObserved).IsNull();
        await Assert.That(valueCompleted).IsEqualTo(1);
    }
}
