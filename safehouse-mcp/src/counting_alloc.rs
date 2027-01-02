//! The unit tests' allocator: the system's, counting for the tests that pin
//! what a call asks of it or still holds. A binary has one global allocator,
//! so it is shared by the tests that read it.

use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    sync::{
        atomic::{AtomicIsize, Ordering},
        Mutex,
    },
};

struct CountingAllocator;

thread_local! {
    /// The calling thread's allocator requests, so a test can pin how many a
    /// call makes without seeing the tests running beside it.
    pub static ALLOCATIONS: Cell<usize> = const { Cell::new(0) };
    /// Largest allocation requested on this thread since the last reset.
    pub static LARGEST_ALLOCATION: Cell<usize> = const { Cell::new(0) };
    /// Set on the one thread whose bytes [`HELD`] follows.
    static COUNTED: Cell<bool> = const { Cell::new(false) };
}

/// The bytes the counted thread has allocated and not freed. It is not
/// thread-local because the thread that reads it is not the one counted.
static HELD: AtomicIsize = AtomicIsize::new(0);

/// One counted thread at a time.
static COUNTING: Mutex<()> = Mutex::new(());

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

fn record_request(size: usize) {
    ALLOCATIONS.set(ALLOCATIONS.get() + 1);
    LARGEST_ALLOCATION.set(LARGEST_ALLOCATION.get().max(size));
}

fn hold(bytes: isize) {
    if COUNTED.get() {
        HELD.fetch_add(bytes, Ordering::Relaxed);
    }
}

// SAFETY: every request is forwarded unchanged to `System`; the counters are
// thread-local `Cell`s with no destructor and an atomic, so touching them
// allocates nothing and is valid for the whole life of the thread.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        record_request(layout.size());
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            hold(layout.size() as isize);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
        hold(-(layout.size() as isize));
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        record_request(layout.size());
        let ptr = unsafe { System.alloc_zeroed(layout) };
        if !ptr.is_null() {
            hold(layout.size() as isize);
        }
        ptr
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        record_request(new_size);
        let new = unsafe { System.realloc(ptr, layout, new_size) };
        if !new.is_null() {
            hold(new_size as isize - layout.size() as isize);
        }
        new
    }
}

/// Runs `call` with what this thread allocates and frees counted from zero.
/// While it runs, [`held`] tells any thread how much of that is still live.
/// What `call` frees must be its own, or the count goes below what is held.
pub fn held_while<T>(call: impl FnOnce() -> T) -> T {
    struct Counted;
    impl Drop for Counted {
        fn drop(&mut self) {
            COUNTED.set(false);
        }
    }
    let _one_at_a_time = COUNTING.lock().unwrap_or_else(|e| e.into_inner());
    HELD.store(0, Ordering::Relaxed);
    COUNTED.set(true);
    let _counted = Counted;
    call()
}

/// The bytes the thread inside [`held_while`] holds at this moment.
pub fn held() -> isize {
    HELD.load(Ordering::Relaxed)
}
