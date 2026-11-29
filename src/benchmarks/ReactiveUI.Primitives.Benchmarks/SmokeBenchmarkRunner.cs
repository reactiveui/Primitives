// Copyright (c) 2019-2026 ReactiveUI Association Incorporated. All rights reserved.
// ReactiveUI Association Incorporated licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Text;

namespace ReactiveUI.Primitives.Benchmarks;

/// <summary>Runs each scenario once and writes consecutive key=value rows for parity comparison.</summary>
/// <param name="output">The builder that receives the result rows.</param>
internal sealed class SmokeBenchmarkRunner(StringBuilder output)
{
    /// <summary>Runs the deterministic smoke benchmark scenarios and appends their results to the output builder.</summary>
    /// <returns>A task that completes when all smoke benchmarks have run.</returns>
    internal async Task RunAsync()
    {
        RunSignalFactorySmoke();
        await RunOperatorSmokeAsync();
        RunSubjectSmoke();
        RunAsyncBridgeSmoke();
        await RunOperatorAndFactorySmokeBenchmarksAsync();
        RunCoreRuntimeSmokeBenchmarks();
    }

    /// <summary>Runs the scalar, factory, and enumerable-source smoke benchmarks.</summary>
    private void RunSignalFactorySmoke()
    {
        ScalarSignalBenchmarks scalar = new();
        Report($"PrimitivesReturnSubscribe={scalar.PrimitivesReturnSubscribe()}");
        Report($"SystemReactiveReturnSubscribe={scalar.SystemReactiveReturnSubscribe()}");
        Report($"R3ReturnSubscribe={scalar.R3ReturnSubscribe()}");

        FactorySignalBenchmarks factory = new();
        Report($"PrimitivesEmptySubscribe={factory.PrimitivesEmptySubscribe()}");
        Report($"SystemReactiveEmptySubscribe={factory.SystemReactiveEmptySubscribe()}");
        Report($"R3EmptySubscribe={factory.R3EmptySubscribe()}");
        Report($"PrimitivesRangeSubscribe={factory.PrimitivesRangeSubscribe()}");
        Report($"SystemReactiveRangeSubscribe={factory.SystemReactiveRangeSubscribe()}");
        Report($"R3RangeSubscribe={factory.R3RangeSubscribe()}");
        Report($"PrimitivesRepeatSubscribe={factory.PrimitivesRepeatSubscribe()}");
        Report($"SystemReactiveRepeatSubscribe={factory.SystemReactiveRepeatSubscribe()}");
        Report($"R3RepeatSubscribe={factory.R3RepeatSubscribe()}");
        Report($"PrimitivesThrowSubscribe={factory.PrimitivesThrowSubscribe()}");
        Report($"SystemReactiveThrowSubscribe={factory.SystemReactiveThrowSubscribe()}");
        Report($"R3ThrowSubscribe={factory.R3ThrowSubscribe()}");

        FactoryFromEnumerableBenchmarks fromEnumerable = new();
        Report($"PrimitivesFromEnumerableSubscribe={fromEnumerable.PrimitivesFromEnumerableSubscribe()}");
        Report(
            $"SystemReactiveToObservableSubscribe={fromEnumerable.SystemReactiveToObservableSubscribe()}");
        Report($"R3ToObservableSubscribe={fromEnumerable.R3ToObservableSubscribe()}");
    }

    /// <summary>Runs the projection, start-with, flat-map, and zip operator smoke benchmarks.</summary>
    /// <returns>A task that completes when the operator smoke benchmarks have run.</returns>
    private async Task RunOperatorSmokeAsync()
    {
        OperatorMapKeepBenchmarks operators = new();
        Report($"PrimitivesRangeMapKeep={operators.PrimitivesRangeMapKeep()}");
        Report($"SystemReactiveRangeSelectWhere={operators.SystemReactiveRangeSelectWhere()}");
        Report($"R3RangeSelectWhere={operators.R3RangeSelectWhere()}");
        Report($"PrimitivesAggregateAnyCount={operators.PrimitivesAggregateAnyCount()}");
        Report($"SystemReactiveAggregateAnyCount={operators.SystemReactiveAggregateAnyCount()}");
        Report($"R3AggregateAnyCount={await operators.R3AggregateAnyCount()}");

        OperatorStartWithAppendDefaultIfEmptyBenchmarks startWith = new();
        Report(
            $"PrimitivesStartWithAppendDefaultIfEmpty={startWith.PrimitivesStartWithAppendDefaultIfEmpty()}");
        Report(
            $"SystemReactiveStartWithAppendDefaultIfEmpty={startWith.SystemReactiveStartWithAppendDefaultIfEmpty()}");
        Report(
            $"R3PrependAppendDefaultIfEmpty={startWith.R3PrependAppendDefaultIfEmpty()}");
        Report($"PrimitivesDefaultIfEmptyEmpty={startWith.PrimitivesDefaultIfEmptyEmpty()}");
        Report($"SystemReactiveDefaultIfEmptyEmpty={startWith.SystemReactiveDefaultIfEmptyEmpty()}");
        Report($"R3DefaultIfEmptyEmpty={startWith.R3DefaultIfEmptyEmpty()}");

        OperatorFlatMapRangeBenchmarks flatMap = new();
        Report($"PrimitivesFlatMapRange={flatMap.PrimitivesFlatMapRange()}");
        Report($"SystemReactiveSelectManyRange={flatMap.SystemReactiveSelectManyRange()}");
        Report($"R3SelectManyRange={flatMap.R3SelectManyRange()}");

        OperatorZipBenchmarks zip = new();
        Report($"PrimitivesZip={zip.PrimitivesZip()}");
        Report($"SystemReactiveZip={zip.SystemReactiveZip()}");
        Report($"R3Zip={zip.R3Zip()}");
    }

    /// <summary>Runs the subject throughput, subscription, state, and replay smoke benchmarks.</summary>
    private void RunSubjectSmoke()
    {
        SubjectThroughputBenchmarks throughput = new();
        Report($"PrimitivesSubjectEmitN32={throughput.PrimitivesSubjectEmit32()}");
        Report($"SystemReactiveSubjectEmitN32={throughput.SystemReactiveSubjectEmit32()}");
        Report($"R3SubjectEmitN32={throughput.R3SubjectEmit32()}");
        Report($"PrimitivesSubjectEmitN1024={throughput.PrimitivesSubjectEmit1024()}");
        Report($"SystemReactiveSubjectEmitN1024={throughput.SystemReactiveSubjectEmit1024()}");
        Report($"R3SubjectEmitN1024={throughput.R3SubjectEmit1024()}");

        SubjectSubscriptionBenchmarks subscriptions = new();
        Report($"PrimitivesSubjectSubscribeDispose8={subscriptions.PrimitivesSubjectSubscribeDispose8()}");
        Report(
            $"SystemReactiveSubjectSubscribeDispose8={subscriptions.SystemReactiveSubjectSubscribeDispose8()}");
        Report($"R3SubjectSubscribeDispose8={subscriptions.R3SubjectSubscribeDispose8()}");
        Report($"PrimitivesSubjectSubscribeDispose64={subscriptions.PrimitivesSubjectSubscribeDispose64()}");
        Report(
            $"SystemReactiveSubjectSubscribeDispose64={subscriptions.SystemReactiveSubjectSubscribeDispose64()}");
        Report($"R3SubjectSubscribeDispose64={subscriptions.R3SubjectSubscribeDispose64()}");

        StatefulSignalBenchmarks stateful = new();
        Report($"PrimitivesStateSignal32={stateful.PrimitivesStateSignal32()}");
        Report($"SystemReactiveBehaviorSubject32={stateful.SystemReactiveBehaviorSubject32()}");
        Report($"R3BehaviorSubject32={stateful.R3BehaviorSubject32()}");
        Report($"PrimitivesStateSignal1024={stateful.PrimitivesStateSignal1024()}");
        Report($"SystemReactiveBehaviorSubject1024={stateful.SystemReactiveBehaviorSubject1024()}");
        Report($"R3BehaviorSubject1024={stateful.R3BehaviorSubject1024()}");

        ReplaySignalBenchmarks history = new();
        Report($"PrimitivesHistorySubscribe={history.PrimitivesHistorySubscribe()}");
        Report($"SystemReactiveReplaySubscribe={history.SystemReactiveReplaySubscribe()}");
        Report($"R3ReplaySubscribe={history.R3ReplaySubscribe()}");
    }

    /// <summary>Runs the completed-task bridge smoke benchmarks.</summary>
    private void RunAsyncBridgeSmoke()
    {
        AsyncBridgeBenchmarks taskBridge = new();
        Report($"PrimitivesCompletedTaskBridge={taskBridge.PrimitivesCompletedTaskBridge()}");
        Report($"SystemReactiveCompletedTaskBridge={taskBridge.SystemReactiveCompletedTaskBridge()}");
        Report($"R3CompletedTaskBridge={taskBridge.R3CompletedTaskBridge()}");
    }

    /// <summary>Runs operator and factory smoke benchmarks and prints their results.</summary>
    /// <returns>The asynchronous benchmark run.</returns>
    private async Task RunOperatorAndFactorySmokeBenchmarksAsync()
    {
        await RunFactoryAdapterExpansionSmokeAsync();
        RunTimeSchedulerSmoke();
        RunHigherOrderSmoke();
        await RunTerminalCollectionSmokeAsync();
        RunConnectableShareSmoke();
        await RunStateTaskCommandSmokeAsync();
    }

    /// <summary>Runs the factory-adapter expansion smoke benchmarks and appends their results to the output builder.</summary>
    /// <returns>A task that completes when the factory-adapter smoke benchmarks have run.</returns>
    private async Task RunFactoryAdapterExpansionSmokeAsync()
    {
        FactoryAdapterExpansionBenchmarks factoryAdapters = new();
        Report($"PrimitivesCreateSubscribe={factoryAdapters.PrimitivesCreateSubscribe()}");
        Report($"SystemReactiveCreateSubscribe={factoryAdapters.SystemReactiveCreateSubscribe()}");
        Report($"R3CreateSubscribe={factoryAdapters.R3CreateSubscribe()}");
        Report($"PrimitivesCreateSafeSubscribe={factoryAdapters.PrimitivesCreateSafeSubscribe()}");
        Report($"PrimitivesDeferSubscribe={factoryAdapters.PrimitivesDeferSubscribe()}");
        Report($"SystemReactiveDeferSubscribe={factoryAdapters.SystemReactiveDeferSubscribe()}");
        Report($"R3DeferSubscribe={factoryAdapters.R3DeferSubscribe()}");
        Report($"PrimitivesStartSubscribe={factoryAdapters.PrimitivesStartSubscribe()}");
        Report($"SystemReactiveStartSubscribe={factoryAdapters.SystemReactiveStartSubscribe()}");
        Report($"R3StartSubscribe={factoryAdapters.R3StartSubscribe()}");
        Report($"PrimitivesUnfoldSubscribe={factoryAdapters.PrimitivesUnfoldSubscribe()}");
        Report($"SystemReactiveUnfoldSubscribe={factoryAdapters.SystemReactiveUnfoldSubscribe()}");
        Report($"R3UnfoldSubscribe={factoryAdapters.R3UnfoldSubscribe()}");
        Report($"PrimitivesUseSubscribe={factoryAdapters.PrimitivesUseSubscribe()}");
        Report($"SystemReactiveUseSubscribe={factoryAdapters.SystemReactiveUseSubscribe()}");
        Report($"R3UseSubscribe={factoryAdapters.R3UseSubscribe()}");
        Report(
            $"PrimitivesFromAsyncEnumerableSubscribe={await factoryAdapters.PrimitivesFromAsyncEnumerableSubscribeAsync()}");
        Report(
            $"SystemReactiveFromAsyncEnumerableSubscribe={await factoryAdapters.SystemReactiveFromAsyncEnumerableSubscribeAsync()}");
        Report(
            $"R3FromAsyncEnumerableSubscribe={await factoryAdapters.R3FromAsyncEnumerableSubscribeAsync()}");
        Report($"PrimitivesNeverSubscribeDispose={factoryAdapters.PrimitivesNeverSubscribeDispose()}");
        Report(
            $"SystemReactiveNeverSubscribeDispose={factoryAdapters.SystemReactiveNeverSubscribeDispose()}");
        Report($"R3NeverSubscribeDispose={factoryAdapters.R3NeverSubscribeDispose()}");
    }

    /// <summary>Runs the time and scheduler operator smoke benchmarks and appends their results to the output builder.</summary>
    private void RunTimeSchedulerSmoke()
    {
        OperatorTimeSchedulerBenchmarks timeSchedulers = new();
        Report($"PrimitivesDelayRange={timeSchedulers.PrimitivesDelayRange()}");
        Report($"SystemReactiveDelayRange={timeSchedulers.SystemReactiveDelayRange()}");
        Report($"R3DelayRange={timeSchedulers.R3DelayRange()}");
        Report($"PrimitivesDelayStartRange={timeSchedulers.PrimitivesDelayStartRange()}");
        Report($"SystemReactiveDelayStartRange={timeSchedulers.SystemReactiveDelayStartRange()}");
        Report($"R3DelayStartRange={timeSchedulers.R3DelayStartRange()}");
        Report($"PrimitivesThrottleBurst={timeSchedulers.PrimitivesThrottleBurst()}");
        Report($"SystemReactiveThrottleBurst={timeSchedulers.SystemReactiveThrottleBurst()}");
        Report($"R3ThrottleBurst={timeSchedulers.R3ThrottleBurst()}");
        Report($"PrimitivesSampleLatest={timeSchedulers.PrimitivesSampleLatest()}");
        Report($"SystemReactiveSampleLatest={timeSchedulers.SystemReactiveSampleLatest()}");
        Report($"R3SampleLatest={timeSchedulers.R3SampleLatest()}");
        Report($"PrimitivesTimestampRange={timeSchedulers.PrimitivesTimestampRange()}");
        Report($"SystemReactiveTimestampRange={timeSchedulers.SystemReactiveTimestampRange()}");
        Report($"R3TimestampRange={timeSchedulers.R3TimestampRange()}");
        Report($"PrimitivesTimeIntervalRange={timeSchedulers.PrimitivesTimeIntervalRange()}");
        Report($"SystemReactiveTimeIntervalRange={timeSchedulers.SystemReactiveTimeIntervalRange()}");
        Report($"R3TimeIntervalRange={timeSchedulers.R3TimeIntervalRange()}");
        Report($"PrimitivesTimeoutIdle={timeSchedulers.PrimitivesTimeoutIdle()}");
        Report($"SystemReactiveTimeoutIdle={timeSchedulers.SystemReactiveTimeoutIdle()}");
        Report($"R3TimeoutIdle={timeSchedulers.R3TimeoutIdle()}");
        Report($"PrimitivesObserveOnImmediate={timeSchedulers.PrimitivesObserveOnImmediate()}");
        Report($"SystemReactiveObserveOnImmediate={timeSchedulers.SystemReactiveObserveOnImmediate()}");
        Report($"R3ObserveOnImmediate={timeSchedulers.R3ObserveOnImmediate()}");
    }

    /// <summary>Runs the higher-order operator smoke benchmarks and appends their results to the output builder.</summary>
    private void RunHigherOrderSmoke()
    {
        OperatorHigherOrderBenchmarks higherOrder = new();
        Report($"PrimitivesConcatRanges={higherOrder.PrimitivesConcatRanges()}");
        Report($"SystemReactiveConcatRanges={higherOrder.SystemReactiveConcatRanges()}");
        Report($"R3ConcatRanges={higherOrder.R3ConcatRanges()}");
        Report($"PrimitivesMergeRanges={higherOrder.PrimitivesMergeRanges()}");
        Report($"SystemReactiveMergeRanges={higherOrder.SystemReactiveMergeRanges()}");
        Report($"R3MergeRanges={higherOrder.R3MergeRanges()}");
        Report($"PrimitivesRaceRanges={higherOrder.PrimitivesRaceRanges()}");
        Report($"SystemReactiveRaceRanges={higherOrder.SystemReactiveRaceRanges()}");
        Report($"R3RaceRanges={higherOrder.R3RaceRanges()}");
        Report($"PrimitivesSwitchRanges={higherOrder.PrimitivesSwitchRanges()}");
        Report($"SystemReactiveSwitchRanges={higherOrder.SystemReactiveSwitchRanges()}");
        Report($"R3SwitchRanges={higherOrder.R3SwitchRanges()}");
        Report($"PrimitivesCombineLatestRanges={higherOrder.PrimitivesCombineLatestRanges()}");
        Report($"SystemReactiveCombineLatestRanges={higherOrder.SystemReactiveCombineLatestRanges()}");
        Report($"R3CombineLatestRanges={higherOrder.R3CombineLatestRanges()}");
        Report($"PrimitivesWithLatestRanges={higherOrder.PrimitivesWithLatestRanges()}");
        Report($"SystemReactiveWithLatestRanges={higherOrder.SystemReactiveWithLatestRanges()}");
        Report($"R3WithLatestRanges={higherOrder.R3WithLatestRanges()}");
        Report($"PrimitivesForkJoinRanges={higherOrder.PrimitivesForkJoinRanges()}");
        Report($"SystemReactiveForkJoinRanges={higherOrder.SystemReactiveForkJoinRanges()}");
        Report($"R3ForkJoinRanges={higherOrder.R3ForkJoinRanges()}");
    }

    /// <summary>Runs the terminal-collection smoke benchmarks and appends their results to the output builder.</summary>
    /// <returns>A task that completes when the terminal-collection smoke benchmarks have run.</returns>
    private async Task RunTerminalCollectionSmokeAsync()
    {
        TerminalCollectionBenchmarks terminalCollections = new();
        Report($"PrimitivesCollectList={terminalCollections.PrimitivesCollectList()}");
        Report($"SystemReactiveCollectList={terminalCollections.SystemReactiveCollectList()}");
        Report($"R3CollectList={await terminalCollections.R3CollectList()}");
        WriteSynchronousCollectArrayResults(terminalCollections);
        Report($"R3CollectArray={await terminalCollections.R3CollectArray()}");
        Report($"PrimitivesCollectArrayAsync={await terminalCollections.PrimitivesCollectArrayAsync()}");
        Report(
            $"SystemReactiveCollectArrayAsync={await terminalCollections.SystemReactiveCollectArrayAsync()}");
        Report($"R3CollectArrayAsync={await terminalCollections.R3CollectArrayAsync()}");
        Report($"PrimitivesFirstAsync={await terminalCollections.PrimitivesFirstAsync()}");
        Report($"SystemReactiveFirstAsync={await terminalCollections.SystemReactiveFirstAsync()}");
        Report($"R3FirstAsync={await terminalCollections.R3FirstAsync()}");
        Report($"PrimitivesToTask={await terminalCollections.PrimitivesToTask()}");
        Report($"SystemReactiveToTask={await terminalCollections.SystemReactiveToTask()}");
        Report($"R3ToTask={await terminalCollections.R3ToTask()}");
        Report($"PrimitivesCountPredicate={terminalCollections.PrimitivesCountPredicate()}");
        Report($"SystemReactiveCountPredicate={terminalCollections.SystemReactiveCountPredicate()}");
        Report($"R3CountPredicate={await terminalCollections.R3CountPredicate()}");
        Report($"PrimitivesLongCountPredicate={terminalCollections.PrimitivesLongCountPredicate()}");
        Report($"SystemReactiveLongCountPredicate={terminalCollections.SystemReactiveLongCountPredicate()}");
        Report($"R3LongCountPredicate={await terminalCollections.R3LongCountPredicate()}");
        Report($"PrimitivesAllRange={terminalCollections.PrimitivesAllRange()}");
        Report($"SystemReactiveAllRange={terminalCollections.SystemReactiveAllRange()}");
        Report($"R3AllRange={await terminalCollections.R3AllRange()}");
        Report($"PrimitivesContainsRange={terminalCollections.PrimitivesContainsRange()}");
        Report($"SystemReactiveContainsRange={terminalCollections.SystemReactiveContainsRange()}");
        Report($"R3ContainsRange={await terminalCollections.R3ContainsRange()}");
        Report($"PrimitivesAllContains={terminalCollections.PrimitivesAllContains()}");
        Report($"SystemReactiveAllContains={terminalCollections.SystemReactiveAllContains()}");
        Report($"R3AllContains={await terminalCollections.R3AllContains()}");
    }

    /// <summary>Writes the synchronous array-collection smoke results from a non-async method so the synchronous CollectArray benchmarks are measured without awaiting their async overloads.</summary>
    /// <param name="terminalCollections">The terminal-collection benchmarks instance.</param>
    private void WriteSynchronousCollectArrayResults(TerminalCollectionBenchmarks terminalCollections)
    {
        Report($"PrimitivesCollectArray={terminalCollections.PrimitivesCollectArray()}");
        Report($"SystemReactiveCollectArray={terminalCollections.SystemReactiveCollectArray()}");
    }

    /// <summary>Runs the connectable/share smoke benchmarks and appends their results to the output builder.</summary>
    private void RunConnectableShareSmoke()
    {
        ConnectableShareBenchmarks connectableShare = new();
        Report($"PrimitivesPublishLiveConnect={connectableShare.PrimitivesPublishLiveConnect()}");
        Report($"SystemReactivePublishLiveConnect={connectableShare.SystemReactivePublishLiveConnect()}");
        Report($"R3PublishLiveConnect={connectableShare.R3PublishLiveConnect()}");
        Report($"PrimitivesShareLiveSubscribe={connectableShare.PrimitivesShareLiveSubscribe()}");
        Report($"SystemReactiveShareLiveSubscribe={connectableShare.SystemReactiveShareLiveSubscribe()}");
        Report($"R3ShareLiveSubscribe={connectableShare.R3ShareLiveSubscribe()}");
        Report($"PrimitivesReplayLiveLateSubscribe={connectableShare.PrimitivesReplayLiveLateSubscribe()}");
        Report(
            $"SystemReactiveReplayLiveLateSubscribe={connectableShare.SystemReactiveReplayLiveLateSubscribe()}");
        Report($"R3ReplayLiveLateSubscribe={connectableShare.R3ReplayLiveLateSubscribe()}");
        Report($"PrimitivesRefCountSubscribe={connectableShare.PrimitivesRefCountSubscribe()}");
        Report($"R3RefCountSubscribe={connectableShare.R3RefCountSubscribe()}");
        Report($"PrimitivesAutoConnectSubscribe={connectableShare.PrimitivesAutoConnectSubscribe()}");
        Report(
            $"SystemReactiveAutoConnectSubscribe={connectableShare.SystemReactiveAutoConnectSubscribe()}");
    }

    /// <summary>Runs the state, task, and command smoke benchmarks and appends their results to the output builder.</summary>
    /// <returns>A task that completes when the state/task/command smoke benchmarks have run.</returns>
    private async Task RunStateTaskCommandSmokeAsync()
    {
        StateTaskCommandBenchmarks stateTaskCommand = new();
        Report($"PrimitivesStateSignalUpdates={stateTaskCommand.PrimitivesStateSignalUpdates()}");
        Report($"SystemReactiveStateSignalUpdates={stateTaskCommand.SystemReactiveStateSignalUpdates()}");
        Report($"R3StateSignalUpdates={stateTaskCommand.R3StateSignalUpdates()}");
        Report($"PrimitivesReadOnlyStateProjection={stateTaskCommand.PrimitivesReadOnlyStateProjection()}");
        Report(
            $"SystemReactiveReadOnlyStateProjection={stateTaskCommand.SystemReactiveReadOnlyStateProjection()}");
        Report($"R3ReadOnlyStateProjection={stateTaskCommand.R3ReadOnlyStateProjection()}");
        Report($"PrimitivesTaskSignalSubscribe={stateTaskCommand.PrimitivesTaskSignalSubscribe()}");
        Report($"SystemReactiveTaskSignalSubscribe={stateTaskCommand.SystemReactiveTaskSignalSubscribe()}");
        Report($"R3TaskSignalSubscribe={stateTaskCommand.R3TaskSignalSubscribe()}");
        Report($"PrimitivesCommandExecute={await stateTaskCommand.PrimitivesCommandExecuteAsync()}");
        Report($"SystemReactiveCommandExecute={await stateTaskCommand.SystemReactiveCommandExecuteAsync()}");
        Report($"R3CommandExecute={stateTaskCommand.R3CommandExecute()}");
        Report(
            $"PrimitivesCommandResultSubscribe={await stateTaskCommand.PrimitivesCommandResultSubscribeAsync()}");
        Report(
            $"SystemReactiveCommandResultSubscribe={stateTaskCommand.SystemReactiveCommandResultSubscribe()}");
        Report($"R3CommandResultSubscribe={stateTaskCommand.R3CommandResultSubscribe()}");
    }

    /// <summary>Runs the core-runtime smoke benchmark scenarios and appends their results to the output builder.</summary>
    private void RunCoreRuntimeSmokeBenchmarks()
    {
        CoreRuntimeBenchmarks coreRuntime = new();
        Report($"PrimitivesPocketDispose={coreRuntime.PrimitivesPocketDispose()}");
        Report($"SystemReactiveCompositeDispose={coreRuntime.SystemReactiveCompositeDispose()}");
        Report($"R3CompositeDispose={coreRuntime.R3CompositeDispose()}");
        Report($"PrimitivesCurrentThreadSchedule={coreRuntime.PrimitivesCurrentThreadSchedule()}");
        Report(
            $"SystemReactiveCurrentThreadSchedule={coreRuntime.SystemReactiveCurrentThreadSchedule()}");
        Report($"R3CurrentThreadSchedule={coreRuntime.R3CurrentThreadSchedule()}");
        Report($"PrimitivesSafeWitness={coreRuntime.PrimitivesSafeWitness()}");
        Report($"SystemReactiveSafeWitness={coreRuntime.SystemReactiveSafeWitness()}");
        Report($"R3SafeWitness={coreRuntime.R3SafeWitness()}");
        Report($"PrimitivesCompletedSpark={coreRuntime.PrimitivesCompletedSpark()}");
        Report($"SystemReactiveCompletedSpark={coreRuntime.SystemReactiveCompletedSpark()}");
        Report($"R3CompletedSpark={coreRuntime.R3CompletedSpark()}");
    }

    /// <summary>Appends one result row to the output builder.</summary>
    /// <param name="row">The result row to append.</param>
    private void Report(string row) => _ = output.AppendLine(row);
}
