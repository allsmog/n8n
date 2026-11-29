import { sleep } from '@n8n/utils/sleep';

import { ConcurrencyQueue } from '../concurrency-queue';

describe('ConcurrencyQueue', () => {
	beforeAll(() => {
		vi.useFakeTimers();
	});

	it('should limit concurrency', async () => {
		const queue = new ConcurrencyQueue(1);
		const state: Record<string, 'started' | 'finished'> = {};

		// eslint-disable-next-line @typescript-eslint/promise-function-async
		const sleepSpy = vi.fn(() => sleep(500));

		const testFn = async (item: { executionId: string }) => {
			await queue.enqueue(item.executionId);
			state[item.executionId] = 'started';
			await sleepSpy();
			queue.dequeue();
			state[item.executionId] = 'finished';
		};

		void Promise.all([
			testFn({ executionId: '1' }),
			testFn({ executionId: '2' }),
			testFn({ executionId: '3' }),
			testFn({ executionId: '4' }),
			testFn({ executionId: '5' }),
		]);

		// At T+0 seconds this method hasn't yielded to the event-loop, so no `testFn` calls are made
		expect(sleepSpy).toHaveBeenCalledTimes(0);
		expect(state).toEqual({});

		// At T+0.4 seconds the first `testFn` has been called, but hasn't resolved
		await vi.advanceTimersByTimeAsync(400);
		expect(sleepSpy).toHaveBeenCalledTimes(1);
		expect(state).toEqual({ 1: 'started' });

		// At T+0.5 seconds the first promise has resolved, and the second one has stared
		await vi.advanceTimersByTimeAsync(100);
		expect(sleepSpy).toHaveBeenCalledTimes(2);
		expect(state).toEqual({ 1: 'finished', 2: 'started' });

		// At T+1 seconds the first two promises have resolved, and the third one has stared
		await vi.advanceTimersByTimeAsync(500);
		expect(sleepSpy).toHaveBeenCalledTimes(3);
		expect(state).toEqual({ 1: 'finished', 2: 'finished', 3: 'started' });

		// If the fourth promise is removed, the fifth one still waits for the third one
		queue.remove('4');
		await vi.advanceTimersByTimeAsync(1);
		expect(sleepSpy).toHaveBeenCalledTimes(3);
		expect(state).toEqual({ 1: 'finished', 2: 'finished', 3: 'started' });

		// At T+1.5 seconds the third promise has resolved, and the fifth one has started
		await vi.advanceTimersByTimeAsync(499);
		expect(sleepSpy).toHaveBeenCalledTimes(4);
		expect(state).toEqual({ 1: 'finished', 2: 'finished', 3: 'finished', 5: 'started' });

		// at T+5 seconds, all but the fourth promise should be resolved
		await vi.advanceTimersByTimeAsync(3500);
		expect(sleepSpy).toHaveBeenCalledTimes(4);
		expect(state).toEqual({ 1: 'finished', 2: 'finished', 3: 'finished', 5: 'finished' });
	});

	it('should not release a waiting execution when another waiting execution is removed', async () => {
		const queue = new ConcurrencyQueue(1);
		const released = vi.fn();
		queue.on('execution-released', released);

		await queue.enqueue('1');
		void queue.enqueue('2');
		void queue.enqueue('3');
		expect(queue.currentCapacity).toBe(-2);

		queue.remove('2');

		expect(released).not.toHaveBeenCalled();
		expect(queue.getAll()).toEqual(new Set(['3']));
		expect(queue.currentCapacity).toBe(-1);

		queue.dequeue();

		expect(released).toHaveBeenCalledWith('3');
		expect(queue.currentCapacity).toBe(0);
	});

	it('should release no execution when all waiting executions are removed', () => {
		const queue = new ConcurrencyQueue(1);
		const released = vi.fn();
		queue.on('execution-released', released);

		void queue.enqueue('1');
		for (const id of ['2', '3', '4', '5']) void queue.enqueue(id);

		for (const id of queue.getAll()) queue.remove(id);

		expect(released).not.toHaveBeenCalled();
		expect(queue.getAll().size).toBe(0);
		expect(queue.currentCapacity).toBe(0);
	});

	it('should debounce emitting of the `concurrency-check` event', async () => {
		const queue = new ConcurrencyQueue(10);
		const emitSpy = vi.fn();
		queue.on('concurrency-check', emitSpy);

		// eslint-disable-next-line @typescript-eslint/promise-function-async
		Array.from({ length: 10 }, (_, i) => i).forEach(() => queue.enqueue('1'));

		expect(queue.currentCapacity).toBe(0);
		await vi.advanceTimersByTimeAsync(1000);
		expect(emitSpy).toHaveBeenCalledTimes(1);
	});
});
