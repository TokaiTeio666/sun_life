package main

import "testing"

func TestConsecutiveOnes(t *testing.T) {
	cases := map[uint64]int{0: 0, 0b1: 1, 0b0111: 3, 0b1011: 2, 0b1110: 0}
	for in, want := range cases {
		if got := consecutiveOnes(in); got != want {
			t.Errorf("consecutiveOnes(%b)=%d want %d", in, got, want)
		}
	}
}

func TestPhoneRegex(t *testing.T) {
	for _, p := range []string{"13812345678", "19912345678", "17012345678"} {
		if !phoneRegex.MatchString(p) {
			t.Errorf("%s 应当合法", p)
		}
	}
	for _, p := range []string{"", "12345678901", "1381234567", "138123456789", "abc"} {
		if phoneRegex.MatchString(p) {
			t.Errorf("%s 应当非法", p)
		}
	}
}
