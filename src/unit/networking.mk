# The ordinary object tracks networking.c's headers and server build settings.
unit/networking_instrumented.o: networking.c networking.o unit/networking.mk
	$(SERVER_CC) -Og -fno-lto -finstrument-functions -c $< -o $@
