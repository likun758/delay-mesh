// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.timewheel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.delaymesh.timewheel.JobRunner.Job;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.concurrent.RejectedExecutionException;
import org.junit.jupiter.api.Test;

class JobRunnerTest {
    private final ManualWorkers workers = new ManualWorkers();
    private final List<Job> finished = new ArrayList<>();
    private boolean stopped;

    @Test
    void runsTheJobsInOrderInOneTask() {
        JobRunner jobs = new JobRunner(workers, finished::add, () -> stopped);
        jobs.request(EnumSet.of(Job.RECOUNT, Job.STAT));
        jobs.request(EnumSet.of(Job.LOAD, Job.STAT));
        assertEquals(1, workers.size());
        workers.runOne();
        assertEquals(List.of(Job.LOAD, Job.STAT, Job.RECOUNT), finished);
        assertEquals(0, workers.size());
    }

    @Test
    void skipsAJobThatHasNotFinishedAndLetsOthersFollow() {
        List<JobRunner> self = new ArrayList<>();
        JobRunner jobs =
                new JobRunner(
                        workers,
                        job -> {
                            finished.add(job);
                            if (job == Job.STAT) {
                                self.getFirst().request(EnumSet.of(Job.STAT, Job.LOAD));
                                assertEquals(0, workers.size());
                            }
                        },
                        () -> stopped);
        self.add(jobs);
        jobs.request(EnumSet.of(Job.STAT));
        workers.runOne();
        assertEquals(1, workers.size());
        workers.runAll();
        assertEquals(List.of(Job.STAT, Job.LOAD), finished);
    }

    @Test
    void continuesAfterAnError() {
        JobRunner jobs =
                new JobRunner(
                        workers,
                        job -> {
                            finished.add(job);
                            throw new AssertionError("an error of the test");
                        },
                        () -> stopped);
        jobs.request(EnumSet.of(Job.LOAD));
        assertThrows(AssertionError.class, workers::runOne);
        jobs.request(EnumSet.of(Job.LOAD));
        assertEquals(1, workers.size());
    }

    @Test
    void mayBeRejectedOnlyAfterTheStop() {
        JobRunner jobs = new JobRunner(workers, finished::add, () -> stopped);
        workers.shutdownNow();
        stopped = true;
        jobs.request(EnumSet.of(Job.LOAD));
        stopped = false;
        JobRunner other = new JobRunner(workers, finished::add, () -> stopped);
        assertThrows(RejectedExecutionException.class, () -> other.request(EnumSet.of(Job.LOAD)));
        assertEquals(List.of(), finished);
    }
}
