//! A small ordered parallel map, used to encode segment blocks on several
//! threads when writing (`SegmentWriter::add_trades`) and to read and
//! aggregate scan units (segment blocks) when querying (the `query` crate).

use std::sync::atomic::{AtomicUsize, Ordering};

/// Runs `f` on every item, on up to `threads` threads, and returns the
/// results in item order, whatever order they were computed in.
///
/// Each thread repeatedly takes the next unclaimed index from a shared
/// counter, so a fast core simply ends up doing more items than a slow one.
/// Each thread keeps its own list of `(index, result)` pairs, and at the end
/// the caller puts every result in its slot. The calling thread works too, so
/// `threads` counts it: at most `threads - 1` threads are spawned, and never
/// more than there are items.
///
/// With `threads <= 1` or fewer than two items, everything runs on the
/// calling thread and nothing is spawned.
///
/// A panic in `f` is passed on to the caller (the other threads finish
/// their items first; nothing hangs).
pub fn map_in_order<T, R, F>(items: &[T], threads: usize, f: F) -> Vec<R>
where
    T: Sync,
    R: Send,
    F: Fn(&T) -> R + Sync,
{
    let threads = threads.min(items.len());
    if threads <= 1 {
        return items.iter().map(f).collect();
    }

    let next = AtomicUsize::new(0);
    let work = || {
        let mut done = Vec::new();
        loop {
            // Relaxed is enough: the counter only hands out distinct indexes;
            // the results travel back through `join`, which synchronises.
            let i = next.fetch_add(1, Ordering::Relaxed);
            let Some(item) = items.get(i) else { break };
            done.push((i, f(item)));
        }
        done
    };

    let mut slots: Vec<Option<R>> = items.iter().map(|_| None).collect();
    std::thread::scope(|scope| {
        // `work` holds only references, so each spawn gets its own copy.
        let helpers: Vec<_> = (1..threads).map(|_| scope.spawn(work)).collect();
        let mut finished = vec![work()];
        for helper in helpers {
            match helper.join() {
                Ok(done) => finished.push(done),
                Err(panic) => std::panic::resume_unwind(panic),
            }
        }
        for (i, result) in finished.into_iter().flatten() {
            slots[i] = Some(result);
        }
    });

    // Every index below items.len() was taken by exactly one thread, and a
    // thread only stops once the counter is past the end.
    slots
        .into_iter()
        .map(|slot| slot.expect("every item has a result"))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use std::sync::Mutex;
    use std::thread::ThreadId;

    #[test]
    fn results_come_back_in_item_order_each_item_once() {
        let items: Vec<u64> = (0..1_000).collect();
        for threads in [0, 1, 2, 3, 8] {
            let calls: Vec<AtomicUsize> = items.iter().map(|_| AtomicUsize::new(0)).collect();
            let out = map_in_order(&items, threads, |&x| {
                calls[x as usize].fetch_add(1, Ordering::Relaxed);
                // Uneven work, so threads finish items out of order.
                if x % 7 == 0 {
                    std::thread::yield_now();
                }
                x * 2
            });
            assert_eq!(out, items.iter().map(|x| x * 2).collect::<Vec<_>>());
            assert!(calls.iter().all(|c| c.load(Ordering::Relaxed) == 1));
        }
    }

    /// The set of threads that ran `f`.
    fn threads_used(items: &[u32], threads: usize) -> HashSet<ThreadId> {
        let seen = Mutex::new(HashSet::new());
        map_in_order(items, threads, |_| {
            // Long enough that a spawned thread gets a share of the items.
            std::thread::sleep(std::time::Duration::from_millis(2));
            seen.lock().unwrap().insert(std::thread::current().id());
        });
        seen.into_inner().unwrap()
    }

    #[test]
    fn one_thread_or_one_item_runs_inline() {
        let me = std::thread::current().id();
        let inline = HashSet::from([me]);
        assert_eq!(threads_used(&[1, 2, 3], 1), inline);
        assert_eq!(threads_used(&[1, 2, 3], 0), inline);
        assert_eq!(threads_used(&[1], 8), inline);
        assert!(map_in_order(&[] as &[u32], 8, |&x| x).is_empty());
    }

    #[test]
    fn more_threads_than_items() {
        let items = [10u32, 20, 30];
        assert_eq!(map_in_order(&items, 16, |&x| x + 1), vec![11, 21, 31]);
        // At most one thread per item, the caller's included.
        assert!(threads_used(&items, 16).len() <= items.len());
    }

    #[test]
    #[should_panic(expected = "boom on item 5")]
    fn a_panic_in_a_worker_reaches_the_caller() {
        let items: Vec<u32> = (0..40).collect();
        map_in_order(&items, 4, |&x| {
            if x == 5 {
                panic!("boom on item {x}");
            }
            x
        });
    }
}
