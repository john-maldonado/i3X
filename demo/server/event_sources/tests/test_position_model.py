"""Executable illustrations, not server or database tests."""
from dataclasses import dataclass, field
import pytest

@dataclass
class Registration:
    ack: int = 0
    issued: set[int] = field(default_factory=set)
    def batch(self, rows, matches, limit, scan_limit):
        output = []
        checkpoint = self.ack
        for position, value in [(p,v) for p,v in rows if p > self.ack][:scan_limit]:
            if matches(value):
                if len(output) == limit:
                    break
                output.append(position)
            checkpoint = position
        self.issued.update([*output, checkpoint])
        return output, checkpoint
    def acknowledge(self, pos):
        if pos not in self.issued:
            raise ValueError('not issued')
        self.ack = max(self.ack,pos)

ROWS = [(1,'batch'),(2,'other'),(3,'batch'),(4,'other'),(5,'batch')]

def test_ordinary_sequence_can_skip_late_commit():
    visible = [(102,'batch')]
    reg = Registration(100)
    _, checkpoint = reg.batch(visible, lambda _: True, 10, 10)
    reg.acknowledge(checkpoint)
    visible = [(101,'batch'),*visible]
    assert reg.batch(visible, lambda _: True, 10, 10)[0] == []
    # Demonstrates why a sequence by itself is unsafe; not a test of PG locking.

def test_checkpoint_does_not_skip_undelivered_match():
    r = Registration()
    assert r.batch(ROWS,lambda v:v=='batch',1,10) == ([1],2)
    r.acknowledge(2)
    assert r.batch(ROWS,lambda v:v=='batch',1,10) == ([3],4)

def test_checkpoint_across_nonmatches():
    r = Registration()
    assert r.batch(ROWS,lambda v:False,1,3) == ([],3)
    r.acknowledge(3)
    assert r.ack == 3

def test_unacknowledged_redelivery_and_stale_ack():
    r = Registration()
    assert r.batch(ROWS,lambda _:True,2,10) == ([1,2],2)
    assert r.batch(ROWS,lambda _:True,2,10) == ([1,2],2)
    r.acknowledge(2)
    r.acknowledge(1)
    assert r.ack == 2

def test_separate_registrations_and_unissued_ack():
    a,b = Registration(),Registration()
    a.batch(ROWS,lambda v:v=='batch',1,10)
    b.batch(ROWS,lambda v:v=='other',1,10)
    a.acknowledge(1)
    assert b.ack == 0
    with pytest.raises(ValueError): b.acknowledge(5)

def test_late_occurrence_does_not_change_position_scan():
    r=Registration(2)
    rows=[(1,'2026-01-01'),(2,'2026-01-02'),(3,'2025-12-31')]
    assert r.batch(rows,lambda _:True,2,10)==([3],3)
