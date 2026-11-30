// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Reactive.Linq;
using System.Runtime.CompilerServices;
using CsCheck;
using ReactiveUI.Primitives.Concurrency;
using ReactiveUI.Primitives.Disposables;
using ReactiveUI.Primitives.Extensions.Operators;

namespace ReactiveUI.Primitives.Extensions.Tests.Operators;

/// <summary>Property-based checks for the retry operators and their delay schedule under virtual time.</summary>
public class RetryWithBackoffObservableTests
{
    /// <summary>The most failures or retries generated.</summary>
    private const int CountMaximum = 6;

    /// <summary>The most retries generated when the delay overflow is being exercised.</summary>
    private const int OverflowRetryMaximum = 40;

    /// <summary>The largest delay or cap generated, in ticks (one day).</summary>
    private const long DayTicks = TimeSpan.TicksPerDay;

    /// <summary>The largest initial delay generated for the exact schedule check, in ticks.</summary>
    private const long SmallDelayMaximum = 1000;

    /// <summary>The largest backoff factor generated for the overflow check.</summary>
    private const double FactorMaximum = 1_000_000;

    /// <summary>The largest backoff factor generated for the exact schedule check.</summary>
    private const double SmallFactorMaximum = 3;

    /// <summary>Enough virtual time for every retry of the small schedules to fire.</summary>
    private const long SmallAdvanceTicks = 100_000_000;

    /// <summary>Generates failure and retry counts.</summary>
    private static readonly Gen<int> Counts = Gen.Int[0, CountMaximum];

    /// <summary>Generates backoff factors including hostile ones.</summary>
    private static readonly Gen<double> HostileFactors = Gen.OneOf(
        Gen.Double[0, FactorMaximum],
        Gen.Double[-FactorMaximum, FactorMaximum],
        Gen.OneOf(double.NaN, double.PositiveInfinity, double.NegativeInfinity, double.MaxValue, 0.0, -1.0));

    /// <summary>Generates initial delays in ticks including negative and extreme ones.</summary>
    private static readonly Gen<long> HostileDelays = Gen.OneOf(
        Gen.Long[0, DayTicks],
        Gen.Long[-DayTicks, DayTicks],
        Gen.OneOf(long.MinValue, long.MaxValue, 0L, 1L));

    /// <summary>The source subscribes <c>min(failures, retries) + 1</c> times, forwards every attempt's values in order, and errors only when it fails more often than the budget.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task RetryWithBackoff_WhenTheSourceFailsSeveralTimes_ThenSubscriptionsFollowTheRetryBudget() =>
        await Assert.That(static () => Gen.Select(Counts, Counts, Gen.Long[1, SmallDelayMaximum]).Sample(static (failures, maxRetries, initial) =>
        {
            VirtualClock clock = new();
            List<long> times = [];
            List<int> values = [];
            var errors = 0;
            var completions = 0;
            using var subscription = AttemptSource(failures, times, clock).RetryWithBackoff(maxRetries, TimeSpan.FromTicks(initial), 1.0, null, clock)
                .Subscribe(values.Add, _ => errors++, () => completions++);
            clock.AdvanceBy(TimeSpan.FromTicks(SmallAdvanceTicks));
            var attempts = Math.Min(failures, maxRetries) + 1;

            return times.Count == attempts
                && values.SequenceEqual(Enumerable.Range(0, attempts))
                && errors == (failures > maxRetries ? 1 : 0)
                && completions == (failures > maxRetries ? 0 : 1);
        })).ThrowsNothing();

    /// <summary>The gaps between resubscriptions are never negative and never exceed the cap, whatever the initial delay, factor and retry index.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task RetryWithBackoff_WhenTheDelayMathOverflows_ThenEveryGapIsBetweenZeroAndTheCap() =>
        await Assert.That(static () => Gen.Select(Gen.Int[0, OverflowRetryMaximum], HostileDelays, HostileFactors, Gen.Long[1, DayTicks]).Sample(static (maxRetries, initial, factor, cap) =>
        {
            VirtualClock clock = new();
            List<long> times = [];
            var errors = 0;
            using var subscription = AttemptSource(int.MaxValue, times, clock)
                .RetryWithBackoff(maxRetries, TimeSpan.FromTicks(initial), factor, TimeSpan.FromTicks(cap), clock)
                .Subscribe(static _ => { }, _ => errors++);

            for (var i = 0; i <= maxRetries; i++)
            {
                clock.AdvanceBy(TimeSpan.FromTicks(cap));
            }

            var ok = times.Count == maxRetries + 1 && errors == 1;
            for (var i = 1; i < times.Count; i++)
            {
                var gap = times[i] - times[i - 1];
                ok &= gap >= 0 && gap <= cap;
            }

            return ok;
        })).ThrowsNothing();

    /// <summary>With a growing factor and no cap, each gap equals the exponential model and gaps never shrink.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task RetryWithBackoff_WhenTheFactorIsAtLeastOneAndThereIsNoCap_ThenGapsMatchTheModelAndNeverShrink() =>
        await Assert.That(static () => Gen.Select(Counts, Gen.Long[1, SmallDelayMaximum], Gen.Double[1, SmallFactorMaximum]).Sample(static (maxRetries, initial, factor) =>
        {
            VirtualClock clock = new();
            List<long> times = [];
            using var subscription = AttemptSource(int.MaxValue, times, clock)
                .RetryWithBackoff(maxRetries, TimeSpan.FromTicks(initial), factor, null, clock)
                .Subscribe(static _ => { }, static _ => { });
            clock.AdvanceBy(TimeSpan.FromTicks(SmallAdvanceTicks));
            var ok = times.Count == maxRetries + 1;
            long previous = 0;
            for (var i = 1; i < times.Count; i++)
            {
                var gap = times[i] - times[i - 1];
                ok &= gap == (long)(initial * Math.Pow(factor, i - 1)) && gap >= previous;
                previous = gap;
            }

            return ok;
        })).ThrowsNothing();

    /// <summary>An error the filter rejects goes downstream at once, and the callback runs once per retryable failure, including the one that exhausts the budget.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task RetryWithBackoff_WhenAnErrorIsNotRetryable_ThenItIsForwardedWithoutResubscribing() =>
        await Assert.That(static () => Gen.Select(Counts, Counts).Sample(static (retryableFailures, maxRetries) =>
        {
            VirtualClock clock = new();
            var subscriptions = 0;
            var callbacks = 0;
            Exception? received = null;
            ArgumentException fatal = new("fatal");
            var source = Observable.Create<int>(observer =>
            {
                subscriptions++;
                observer.OnError(subscriptions <= retryableFailures ? new InvalidOperationException() : fatal);
                return EmptyDisposable.Instance;
            });
            RetryBackoffPolicy policy = new(maxRetries, TimeSpan.FromTicks(1), 1.0, null, clock, _ => callbacks++, static error => error is InvalidOperationException);
            using var subscription = new RetryWithBackoffObservable<int>(source, policy).Subscribe(static _ => { }, error => received = error);
            clock.AdvanceBy(TimeSpan.FromTicks(SmallAdvanceTicks));
            var retried = Math.Min(retryableFailures, maxRetries);

            return subscriptions == retried + 1
                && callbacks == (retryableFailures > maxRetries ? maxRetries + 1 : retryableFailures)
                && (retryableFailures > maxRetries ? received is InvalidOperationException : ReferenceEquals(received, fatal));
        })).ThrowsNothing();

    /// <summary>A backoff factor of one resubscribes after exactly the delay each time and stops after the budget.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task RetryWithBackoff_WhenTheFactorIsOne_ThenEveryGapEqualsTheDelay() =>
        await Assert.That(static () => Gen.Select(Counts, Counts, Gen.Long[1, SmallDelayMaximum]).Sample(static (failures, maxRetries, delay) =>
        {
            VirtualClock clock = new();
            List<long> times = [];
            using var subscription = RetryWithBackoffObservable<int>.CreateBackoff(AttemptSource(failures, times, clock), maxRetries, TimeSpan.FromTicks(delay), 1.0, null, clock)
                .Subscribe(static _ => { }, static _ => { });
            clock.AdvanceBy(TimeSpan.FromTicks(SmallAdvanceTicks));
            var ok = times.Count == Math.Min(failures, maxRetries) + 1;
            for (var i = 1; i < times.Count; i++)
            {
                ok &= times[i] - times[i - 1] == delay;
            }

            return ok;
        })).ThrowsNothing();

    /// <summary>The delay selector is asked for each retry index in order and its delays are honoured.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task RetryWithDelayObservable_WhenTheSourceFails_ThenTheSelectorDrivesEveryGap() =>
        await Assert.That(static () => Gen.Select(Counts, Counts, Gen.Long[0, SmallDelayMaximum]).Sample(static (failures, maxRetries, step) =>
        {
            VirtualClock clock = new();
            List<long> times = [];
            List<int> indexes = [];
            using var subscription = new RetryWithDelayObservable<int>(
                    AttemptSource(failures, times, clock),
                    maxRetries,
                    index =>
                    {
                        indexes.Add(index);
                        return TimeSpan.FromTicks(step * (index + 1));
                    },
                    clock)
                .Subscribe(static _ => { }, static _ => { });
            clock.AdvanceBy(TimeSpan.FromTicks(SmallAdvanceTicks));
            var retried = Math.Min(failures, maxRetries);
            var ok = times.Count == retried + 1 && indexes.SequenceEqual(Enumerable.Range(0, retried));
            for (var i = 1; i < times.Count; i++)
            {
                ok &= times[i] - times[i - 1] == step * i;
            }

            return ok;
        })).ThrowsNothing();

    /// <summary>The forever retry resubscribes after every error, forwards the values of every attempt in order and completes with the source.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task RetryForeverObservable_WhenTheSourceFails_ThenResubscribesUntilItCompletes() =>
        await Assert.That(static () => Counts.Sample(static failures =>
        {
            VirtualClock clock = new();
            List<long> times = [];
            List<int> values = [];
            var completions = 0;
            using var subscription = RetryForeverObservable<int>.Create(AttemptSource(failures, times, clock))
                .Subscribe(values.Add, static _ => { }, () => completions++);

            return times.Count == failures + 1 && completions == 1 && values.SequenceEqual(Enumerable.Range(0, failures + 1));
        })).ThrowsNothing();

    /// <summary>Builds a source that emits its attempt number then fails until it has failed the requested number of times, then completes.</summary>
    /// <param name="failures">How many attempts fail.</param>
    /// <param name="times">Receives the virtual time of each subscription.</param>
    /// <param name="clock">The virtual clock.</param>
    /// <returns>The source.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static IObservable<int> AttemptSource(int failures, List<long> times, VirtualClock clock) =>
        Observable.Create<int>(observer =>
        {
            var attempt = times.Count;
            times.Add(clock.Now.Ticks);
            observer.OnNext(attempt);
            if (attempt < failures)
            {
                observer.OnError(new InvalidOperationException());
            }
            else
            {
                observer.OnCompleted();
            }

            return EmptyDisposable.Instance;
        });
}
