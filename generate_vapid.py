from pywebpush import generate_vapid_keypair


def main():
    print("==========================================")
    print("GENERADOR DE KEYS VAPID SOFIA IA")
    print("==========================================\n")
    
    try:
        keypair = generate_vapid_keypair()
    except Exception as e:
        print(f"Error generando keys (¿tienes instalada pywebpush?): {e}")
        print("Instala con: pip install pywebpush")
        return
        
    print("Copia estas variables a tu archivo .env local y en Railway:\n")
    print(f"VAPID_PUBLIC_KEY={keypair['public_key']}")
    print(f"VAPID_PRIVATE_KEY={keypair['private_key']}")
    print("VAPID_CLAIMS_EMAIL=mailto:tu-email@midominio.com")
    print("\n==========================================")
    print("El Frontend usará VAPID_PUBLIC_KEY.")

if __name__ == "__main__":
    main()
