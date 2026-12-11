#ifndef EMILE_TTY_RESTORE_H
#define EMILE_TTY_RESTORE_H
/* Takes, for a raw window, every catchable signal whose default action ends the process and whose
 * disposition is still the default; returns how many. */
int emile_tty_restore_install(void);
/* Gives each signal still holding emile's handler its saved action back. */
void emile_tty_restore_uninstall(void);
/* 1 while the open window holds `sig`, else 0. */
int emile_tty_restore_taken(int sig);
#endif
